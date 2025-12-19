from dataclasses import dataclass
from typing import Optional
from uuid import uuid4
import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point
from influxdb_client.rest import ApiException
from datetime import datetime, timedelta, timezone
import asyncio
import threading
from collections import deque
import sys


# MQTT Configuration
MQTT_BROKER = "7.tcp.eu.ngrok.io"
MQTT_BROKER = "f961965e3c7c40e08f09ba0349c872c9.s1.eu.hivemq.cloud"
MQTT_PORT = 14747
MQTT_PORT = 8883
MQTT_USERNAME = "bridge"
MQTT_PASSWORD = "@4EShiVAVnRH35H$"
MQTT_TOPIC = "typewriter/keypress"
MQTT_KEEPALIVE = 60  # seconds

# InfluxDB Configuration
INFLUX_URL = "https://eu-central-1-1.aws.cloud2.influxdata.com"
INFLUX_TOKEN = "DBzK_BagoPqSsQc3LIB3QCtIz8_Yucda52gkCD-SPemuquK5jc6QAj3h6_oq07Q5rzO__Uk0V3hccyuFfZiNbw=="
INFLUX_ORG = "n/a"
INFLUX_BUCKET = "typewriter"

# Initialize InfluxDB client
influx_client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
write_api = influx_client.write_api()

count = 0
connection_lost_count = 0

@dataclass
class Metrics:
    wpm: float
    words: float
    events: int


class Aggregator:
    """
    Aggregator that computes average words per minute over a sliding time window.

    Each event has a timestamp, and the aggregator maintains a rolling window
    of events within the specified interval. A word is defined as 5 events.
    The average words per minute is recomputed whenever a new event is added.
    """
    def __init__(self, interval_seconds):
        """
        Initialize aggregator with a time window.

        Args:
            interval_seconds: Time window in seconds (e.g., 60 for last 60 seconds)
        """
        self.interval_seconds = interval_seconds
        self.events = deque()  # Store (timestamp, ...) tuples

    def add_event(self, timestamp: Optional[datetime]=None):
        """
        Add an event to the aggregator.

        Args:
            timestamp: Event timestamp (datetime object). If None, uses current time.

        Returns:
            Metrics: Current metrics over the time window (after adding this event)
        """
        if timestamp is None:
            timestamp = datetime.now(timezone.utc)

        # Add the event
        self.events.append(timestamp)
        self._cleanup_old_events(datetime.now(timezone.utc))

    def _cleanup_old_events(self, current_time: datetime):
        """
        Private method to remove events outside the time window.

        Args:
            current_time: Current timestamp (datetime object)
        """
        cutoff_time = current_time - timedelta(seconds=self.interval_seconds)
        while self.events and self.events[0] < cutoff_time:
            self.events.popleft()

    def get_metrics(self):
        """
        Compute average words per minute over the current time window.
        A word is defined as 5 events.

        This method automatically cleans up stale events using the current time
        before computing the average, ensuring the metric is always up-to-date.

        Returns:
            float: Average words per minute, or 0.0 if no events or window too small
        """
        # Clean up old events using current time
        current_time = datetime.now(timezone.utc)
        self._cleanup_old_events(current_time)

        if not self.events:
            return Metrics(wpm=0.0, words=0.0, events=0)

        # Get the time span of events in the window (in seconds)
        oldest = self.events[0]
        # newest = self.events[-1]
        time_span_seconds = (current_time - oldest).total_seconds()

        # If we have only one event or very short time span, use the full interval
        if time_span_seconds < 0.1:  # Less than 100ms
            time_span_seconds = self.interval_seconds

        # Ensure we don't divide by zero
        if time_span_seconds == 0:
            return Metrics(wpm=0.0, words=0.0, events=0)

        # Convert events to words (5 events = 1 word)
        words = len(self.events) / 5.0

        # Convert time span to minutes
        time_span_minutes = time_span_seconds / 60.0

        # Average words per minute = words / time_span_minutes
        return Metrics(wpm=words / time_span_minutes, words=words, events=len(self.events))

    def get_event_count(self):
        """Get the number of events currently in the window."""
        return len(self.events)

    def get_time_window(self):
        """Get the time window in seconds."""
        return self.interval_seconds

# Initialize aggregators
aggregator_60s = Aggregator(60)
aggregator_10s = Aggregator(10)

# Display refresh control
DISPLAY_REFRESH_INTERVAL = 0.5  # Refresh every 500ms for instant updates
display_initialized = False
semaphore = asyncio.Semaphore(1)

def on_connect(client, userdata, flags, rc):
    """Callback when connected to MQTT broker"""
    if rc == 0:
        print(f"✓ Connected to MQTT broker at {MQTT_BROKER}:{MQTT_PORT}")
        # Subscribe (or re-subscribe) on connect/reconnect
        client.subscribe(MQTT_TOPIC)
        print(f"✓ Subscribed to topic: {MQTT_TOPIC}")
    else:
        print(f"✗ Connection failed with code {rc}")
        error_messages = {
            1: "Incorrect protocol version",
            2: "Invalid client identifier",
            3: "Server unavailable",
            4: "Bad username or password",
            5: "Not authorized"
        }
        print(f"  Reason: {error_messages.get(rc, 'Unknown error')}")

def on_disconnect(client, userdata, rc):
    """Callback when disconnected from MQTT broker"""
    global connection_lost_count
    connection_lost_count += 1

    if rc != 0:
        print(f"⚠ Unexpected disconnection from MQTT broker (code: {rc})")
        print(f"  Reconnection attempt #{connection_lost_count}")
        print("  Paho MQTT will attempt to reconnect automatically...")
    else:
        print("✓ Cleanly disconnected from MQTT broker")

async def update_display():
    """Update the console display with current aggregator metrics."""
    global display_initialized

    try:
        if display_initialized:
            # Clear previous display lines (move cursor up 3 lines)
            sys.stdout.write('\033[3A')  # Move cursor up 3 lines

        # Get current metrics (aggregators automatically clean up stale events)
        metrics_60s = aggregator_60s.get_metrics()
        metrics_10s = aggregator_10s.get_metrics()

        # Print updated metrics (overwrite the 3 lines)
        sys.stdout.write('\r\033[K')  # Clear current line
        sys.stdout.write(f"┌─ Words per Minute (5 events = 1 word) ──────────────────────┐\n")
        sys.stdout.write('\033[K')  # Clear line
        sys.stdout.write(f"│ Last 60s: {metrics_60s.wpm:6.2f} WPM ({metrics_60s.words:5.1f} words, {metrics_60s.events:3d} events) │\n")
        sys.stdout.write('\033[K')  # Clear line
        sys.stdout.write(f"│ Last 10s: {metrics_10s.wpm:6.2f} WPM ({metrics_10s.words:5.1f} words, {metrics_10s.events:3d} events) │\n")
        sys.stdout.write('\033[K')  # Clear line
        sys.stdout.write(f"└──────────────────────────────────────────────────────────────┘")
        sys.stdout.flush()

        if not display_initialized:
            display_initialized = True
    except Exception as e:
        # If display update fails, don't crash - just skip it
        print(f"\n  ✗ Failed to update display: {e}. Continuing...")
        pass

# Global reference to the event loop for thread-safe updates
event_loop = None

def on_message(client, userdata, msg):
    """Callback when message received"""
    global count
    count += 1
    timestamp = datetime.now(timezone.utc)

    # Add event to aggregators
    aggregator_60s.add_event(timestamp)
    aggregator_10s.add_event(timestamp)

    try:
        # Use explicit timestamp with nanosecond precision to avoid deduplication
        point = (Point("keypress")
                 .tag("device", "typewriter")
                 .field("pressed", 1)
                 .field("id", str(uuid4()))
                 .time(timestamp))

        write_api.write(bucket=INFLUX_BUCKET, record=point)

    except ApiException as e:
        # Print error on a new line to avoid interfering with display
        print(f"\n  ✗ InfluxDB API error: {e}")
        print(f"    Status: {e.status}, Reason: {e.reason}")
    except Exception as e:
        # Print error on a new line to avoid interfering with display
        print(f"\n  ✗ Failed to write to InfluxDB: {e}")

async def display_refresh_task():
    """Async task to continuously refresh the display."""
    while True:
        async with semaphore:
            await update_display()
        await asyncio.sleep(DISPLAY_REFRESH_INTERVAL)

def run_mqtt_client(mqtt_client):
    """Run MQTT client loop in a thread."""
    try:
        mqtt_client.loop_forever(retry_first_connection=True)
    except Exception as e:
        print(f"\n✗ MQTT client error: {e}")

async def main_async():
    """Async main function to run the bridge."""
    global event_loop

    event_loop = asyncio.get_running_loop()

    print("=" * 60)
    print("TYPEWRITER MQTT → InfluxDB BRIDGE")
    print("=" * 60)
    print(f"MQTT Broker: {MQTT_BROKER}:{MQTT_PORT}")
    print(f"MQTT Topic: {MQTT_TOPIC}")
    print(f"InfluxDB: {INFLUX_URL}")
    print(f"Bucket: {INFLUX_BUCKET}")
    print("=" * 60)

    # Initialize display area
    print("\n┌─ Words per Minute (5 events = 1 word) ──────────────────────┐")
    print("│ Last 60s:   0.00 WPM (  0.0 words,   0 events) │")
    print("│ Last 10s:   0.00 WPM (  0.0 words,   0 events) │")
    print("└──────────────────────────────────────────────────────────────┘")

    # Create MQTT client
    mqtt_client = mqtt.Client(client_id="bridge")
    mqtt_client.tls_set()
    mqtt_client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)

    # Set callbacks
    mqtt_client.on_connect = on_connect
    mqtt_client.on_disconnect = on_disconnect
    mqtt_client.on_message = on_message

    # Enable automatic reconnection
    mqtt_client.reconnect_delay_set(min_delay=1, max_delay=120)

    print("Connecting to MQTT broker...")

    try:
        mqtt_client.connect(MQTT_BROKER, MQTT_PORT, keepalive=MQTT_KEEPALIVE)

        # Start display refresh task
        display_task = asyncio.create_task(display_refresh_task())

        # Run MQTT client in a thread (it's synchronous)
        mqtt_thread = threading.Thread(target=run_mqtt_client, args=(mqtt_client,), daemon=True)
        mqtt_thread.start()

        # Start the network loop (with automatic reconnection)
        print("Starting MQTT loop (automatic reconnection enabled)...\n")

        # Keep the async event loop running
        try:
            await asyncio.Event().wait()  # Wait indefinitely
        except KeyboardInterrupt:
            raise

    except KeyboardInterrupt:
        print("\n\n⚠ Interrupted by user")
        print("Disconnecting...")
        mqtt_client.disconnect()
        influx_client.close()
        print(f"\n✓ Bridge stopped. Total messages processed: {count}")
        display_task.cancel()

    except Exception as e:
        print(f"\n✗ Fatal error: {e}")
        mqtt_client.disconnect()
        influx_client.close()

def main():
    """Main entry point."""
    try:
        asyncio.run(main_async())
    except KeyboardInterrupt:
        print("\n✓ Bridge stopped.")

if __name__ == "__main__":
    main()
