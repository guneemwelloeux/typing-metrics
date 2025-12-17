from uuid import uuid4
import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point
from influxdb_client.rest import ApiException
from datetime import datetime
import time

from paho.mqtt.properties import Properties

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

def on_message(client, userdata, msg):
    """Callback when message received"""
    global count
    count += 1
    timestamp = datetime.utcnow()

    print(f"[{timestamp.strftime('%H:%M:%S')}] Received keypress on {msg.topic} (count: {count})")

    try:
        # Use explicit timestamp with nanosecond precision to avoid deduplication
        point = (Point("keypress")
                 .tag("device", "typewriter")
                 .field("pressed", 1)
                 .field("id", str(uuid4()))
                 .time(timestamp))

        write_api.write(bucket=INFLUX_BUCKET, record=point)
        print(f"  ✓ Written to InfluxDB")

    except ApiException as e:
        print(f"  ✗ InfluxDB API error: {e}")
        print(f"    Status: {e.status}, Reason: {e.reason}")
    except Exception as e:
        print(f"  ✗ Failed to write to InfluxDB: {e}")

def main():
    """Main function to run the bridge"""
    print("=" * 60)
    print("TYPEWRITER MQTT → InfluxDB BRIDGE")
    print("=" * 60)
    print(f"MQTT Broker: {MQTT_BROKER}:{MQTT_PORT}")
    print(f"MQTT Topic: {MQTT_TOPIC}")
    print(f"InfluxDB: {INFLUX_URL}")
    print(f"Bucket: {INFLUX_BUCKET}")
    print("=" * 60)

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

    print("\nConnecting to MQTT broker...")

    try:
        mqtt_client.connect(MQTT_BROKER, MQTT_PORT, keepalive=MQTT_KEEPALIVE)

        # Start the network loop (with automatic reconnection)
        print("Starting MQTT loop (automatic reconnection enabled)...\n")
        mqtt_client.loop_forever(retry_first_connection=True)

    except KeyboardInterrupt:
        print("\n\n⚠ Interrupted by user")
        print("Disconnecting...")
        mqtt_client.disconnect()
        influx_client.close()
        print(f"\n✓ Bridge stopped. Total messages processed: {count}")

    except Exception as e:
        print(f"\n✗ Fatal error: {e}")
        mqtt_client.disconnect()
        influx_client.close()

if __name__ == "__main__":
    main()
