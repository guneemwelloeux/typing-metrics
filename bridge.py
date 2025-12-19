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
import logging

from rich.console import Console
from rich.live import Live
from rich.layout import Layout
from rich.panel import Panel
from rich.text import Text
from rich.logging import RichHandler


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

# Rich UI setup
console = Console()
layout = Layout()
live_display = None  # Will be set in main_async

# Log buffer for displaying logs in the UI
log_buffer = []
MAX_LOG_LINES = 50

# Setup logging with Rich handler
logger = logging.getLogger("bridge")
logger.setLevel(logging.INFO)

class LayoutLogHandler(logging.Handler):
    """Custom logging handler that stores logs in a buffer for display."""
    def __init__(self):
        super().__init__()
        self.setFormatter(logging.Formatter('%(asctime)s - %(levelname)s - %(message)s', datefmt='%H:%M:%S'))

    def emit(self, record):
        try:
            msg = self.format(record)
            log_buffer.append(msg)
            # Keep only the last MAX_LOG_LINES
            if len(log_buffer) > MAX_LOG_LINES:
                log_buffer.pop(0)
        except Exception:
            pass  # Don't crash if logging fails

def on_connect(client, userdata, flags, rc):
    """Callback when connected to MQTT broker"""
    if rc == 0:
        logger.info(f"✓ Connected to MQTT broker at {MQTT_BROKER}:{MQTT_PORT}")
        # Subscribe (or re-subscribe) on connect/reconnect
        client.subscribe(MQTT_TOPIC)
        logger.info(f"✓ Subscribed to topic: {MQTT_TOPIC}")
    else:
        error_messages = {
            1: "Incorrect protocol version",
            2: "Invalid client identifier",
            3: "Server unavailable",
            4: "Bad username or password",
            5: "Not authorized"
        }
        logger.error(f"✗ Connection failed with code {rc}: {error_messages.get(rc, 'Unknown error')}")

def on_disconnect(client, userdata, rc):
    """Callback when disconnected from MQTT broker"""
    global connection_lost_count
    connection_lost_count += 1

    if rc != 0:
        logger.warning(f"⚠ Unexpected disconnection from MQTT broker (code: {rc})")
        logger.info(f"  Reconnection attempt #{connection_lost_count}")
        logger.info("  Paho MQTT will attempt to reconnect automatically...")
    else:
        logger.info("✓ Cleanly disconnected from MQTT broker")

def create_metrics_panel() -> Panel:
    """Create the metrics panel with current aggregator values."""
    global count

    # Get current metrics (aggregators automatically clean up stale events)
    metrics_60s = aggregator_60s.get_metrics()
    metrics_10s = aggregator_10s.get_metrics()

    # Build the metrics display
    metrics_text = Text()
    metrics_text.append("Words per Minute (5 events = 1 word)\n", style="bold")
    metrics_text.append(f"Last 60s: {metrics_60s.wpm:6.2f} WPM ({metrics_60s.words:5.1f} words, {metrics_60s.events:3d} events)\n")
    metrics_text.append(f"Last 10s: {metrics_10s.wpm:6.2f} WPM ({metrics_10s.words:5.1f} words, {metrics_10s.events:3d} events)\n")
    metrics_text.append("\n")
    metrics_text.append(f"Total Events: {count}", style="dim")

    return Panel(metrics_text, title="Metrics", border_style="blue")

def create_logs_panel() -> Panel:
    """Create the logs panel with recent log entries."""
    global log_buffer

    if not log_buffer:
        logs_text = Text("No logs yet...", style="dim")
    else:
        logs_text = Text("\n".join(log_buffer[-20:]))  # Show last 20 lines

    return Panel(logs_text, title="Logs", border_style="green")

async def update_display():
    """Update both the metrics and logs panels in the layout."""
    global layout, live_display

    if live_display is None:
        return

    try:
        # Update the metrics panel
        layout["metrics"].update(create_metrics_panel())
        # Update the logs panel
        layout["logs"].update(create_logs_panel())
    except Exception as e:
        # If display update fails, log it but don't crash
        logger.error(f"Failed to update display: {e}")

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
        logger.error(f"✗ InfluxDB API error: {e}")
        logger.error(f"    Status: {e.status}, Reason: {e.reason}")
    except Exception as e:
        logger.error(f"✗ Failed to write to InfluxDB: {e}")

async def display_refresh_task():
    """Async task to continuously refresh the display."""
    while True:
        await update_display()
        await asyncio.sleep(DISPLAY_REFRESH_INTERVAL)

def run_mqtt_client(mqtt_client):
    """Run MQTT client loop in a thread."""
    try:
        mqtt_client.loop_forever(retry_first_connection=True)
    except Exception as e:
        logger.error(f"✗ MQTT client error: {e}")

async def main_async():
    """Async main function to run the bridge."""
    global layout, live_display

    # Create layout with metrics panel (top) and logging area (bottom)
    layout.split_column(
        Layout(name="metrics", size=6),  # Fixed size for metrics
        Layout(name="logs")                # Remaining space for logs
    )

    # Initialize metrics panel
    layout["metrics"].update(create_metrics_panel())

    # Initialize logs panel with empty content
    layout["logs"].update(create_logs_panel())

    # Setup custom logging handler that stores logs in buffer
    layout_handler = LayoutLogHandler()
    logger.addHandler(layout_handler)

    # Also add RichHandler for formatted output to console (for debugging)
    rich_handler = RichHandler(
        console=console,
        show_time=True,
        show_path=False,
        markup=True,
        rich_tracebacks=True
    )
    logger.addHandler(rich_handler)

    # Log startup information
    logger.info("=" * 60)
    logger.info("TYPEWRITER MQTT → InfluxDB BRIDGE")
    logger.info("=" * 60)
    logger.info(f"MQTT Broker: {MQTT_BROKER}:{MQTT_PORT}")
    logger.info(f"MQTT Topic: {MQTT_TOPIC}")
    logger.info(f"InfluxDB: {INFLUX_URL}")
    logger.info(f"Bucket: {INFLUX_BUCKET}")
    logger.info("=" * 60)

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

    logger.info("Connecting to MQTT broker...")

    try:
        mqtt_client.connect(MQTT_BROKER, MQTT_PORT, keepalive=MQTT_KEEPALIVE)

        # Start display refresh task
        display_task = asyncio.create_task(display_refresh_task())

        # Run MQTT client in a thread (it's synchronous)
        mqtt_thread = threading.Thread(target=run_mqtt_client, args=(mqtt_client,), daemon=True)
        mqtt_thread.start()

        logger.info("Starting MQTT loop (automatic reconnection enabled)...")

        # Use Live display context for the entire layout
        # Note: Rich's Live display will handle the metrics panel updates
        # Logs will appear in the terminal below the Live display area
        with Live(layout, refresh_per_second=2, screen=False) as live:
            live_display = live
            # Keep the async event loop running
            try:
                await asyncio.Event().wait()  # Wait indefinitely
            except KeyboardInterrupt:
                raise

    except KeyboardInterrupt:
        logger.info("\n⚠ Interrupted by user")
        logger.info("Disconnecting...")
        mqtt_client.disconnect()
        influx_client.close()
        logger.info(f"✓ Bridge stopped. Total messages processed: {count}")
        if 'display_task' in locals():
            display_task.cancel()

    except Exception as e:
        logger.error(f"✗ Fatal error: {e}")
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
