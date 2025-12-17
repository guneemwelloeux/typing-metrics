import paho.mqtt.client as mqtt
import time
import random
import numpy as np

# MQTT Configuration - same as bridge.py
MQTT_BROKER = "f961965e3c7c40e08f09ba0349c872c9.s1.eu.hivemq.cloud"
MQTT_PORT = 8883
MQTT_TOPIC = "typewriter/keypress"
MQTT_USERNAME = "microphone"
MQTT_PASSWORD = "Qu0!$OTegEh8CRT7"

def generate_realistic_intervals(num_events, target_cpm=100):
    """
    Generate realistic typing intervals with irregular pauses.

    Args:
        num_events: Number of keypresses
        target_cpm: Target characters per minute (default: 100)

    Returns:
        List of intervals (in seconds) between keypresses
    """
    intervals = []

    # Base interval for target CPM (60 seconds / chars per minute)
    base_interval = 60.0 / target_cpm

    for i in range(num_events - 1):
        # 85% of the time: normal typing (150-350ms, log-normal distribution)
        if random.random() < 0.85:
            # Log-normal distribution for natural typing rhythm
            # Mean around 200ms, with variation
            interval = np.random.lognormal(mean=np.log(0.2), sigma=0.3)
            # Clip to reasonable range
            interval = max(0.1, min(0.6, interval))

        # 10% of the time: short pause (thinking, punctuation)
        elif random.random() < 0.94:  # 10% of remaining 15%
            interval = random.uniform(0.8, 2.5)

        # 5% of the time: longer pause (end of sentence, thinking)
        else:
            interval = random.uniform(2.5, 5.0)

        intervals.append(interval)

    # Adjust intervals to hit target CPM on average
    actual_total = sum(intervals)
    expected_total = (num_events - 1) * base_interval
    scale_factor = expected_total / actual_total if actual_total > 0 else 1.0

    intervals = [i * scale_factor for i in intervals]

    return intervals

def send_realistic_typing(duration_minutes=5, target_cpm=100):
    """
    Simulate realistic typing with irregular intervals and pauses.

    Args:
        duration_minutes: How long to simulate (default: 5 minutes)
        target_cpm: Target characters per minute (default: 100 = 20 WPM)
    """
    client = mqtt.Client(client_id="simulator")
    client.tls_set()
    client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)

    print(f"Connecting to MQTT broker at {MQTT_BROKER}:{MQTT_PORT}...")
    client.connect(MQTT_BROKER, MQTT_PORT)
    client.loop_start()
    time.sleep(1)  # Give time to connect

    # Calculate total events
    num_events = int(duration_minutes * target_cpm)

    print(f"\nSimulating realistic typing:")
    print(f"  Duration: {duration_minutes} minute(s)")
    print(f"  Target: {target_cpm} characters/min ({target_cpm/5:.1f} WPM)")
    print(f"  Total events: {num_events}")
    print(f"  Pattern: Irregular intervals with occasional pauses")
    print()

    # Generate realistic intervals
    intervals = generate_realistic_intervals(num_events, target_cpm)

    start_time = time.time()
    pause_count = 0

    try:
        for i in range(num_events):
            # Publish message
            result = client.publish(MQTT_TOPIC, "1")

            elapsed = time.time() - start_time
            progress = (i + 1) / num_events * 100
            current_cpm = (i + 1) / elapsed * 60 if elapsed > 0 else 0

            # Determine if next interval is a pause
            next_interval = intervals[i] if i < len(intervals) else 0
            is_pause = next_interval > 1.0
            pause_indicator = " [PAUSE]" if is_pause else ""

            if is_pause:
                pause_count += 1

            if result.rc == mqtt.MQTT_ERR_SUCCESS:
                print(f"[{i+1:4d}/{num_events}] "
                      f"Key pressed | "
                      f"Elapsed: {elapsed:6.1f}s | "
                      f"Current: {current_cpm:5.1f} CPM | "
                      f"Progress: {progress:5.1f}%{pause_indicator}")
            else:
                print(f"[{i+1:4d}/{num_events}] Failed (error: {result.rc})")

            # Wait before next event
            if i < num_events - 1:
                time.sleep(next_interval)

    except KeyboardInterrupt:
        print("\n⚠ Interrupted by user")

    total_time = time.time() - start_time
    actual_cpm = num_events / total_time * 60
    actual_wpm = actual_cpm / 5

    print(f"\n{'=' * 60}")
    print(f"✓ Simulation Complete!")
    print(f"  Total events: {i + 1}")
    print(f"  Total time: {total_time:.1f}s ({total_time/60:.1f} minutes)")
    print(f"  Actual rate: {actual_cpm:.1f} CPM ({actual_wpm:.1f} WPM)")
    print(f"  Pauses (>1s): {pause_count}")
    print(f"  Average interval: {total_time/(i+1):.3f}s")
    print(f"{'=' * 60}")

    client.loop_stop()
    client.disconnect()

def send_burst(num_events=60, duration_seconds=30, add_variation=True):
    """
    Send a burst of MQTT messages to simulate typing.

    Args:
        num_events: Number of keypresses to simulate (default: 60)
        duration_seconds: Time to spread events over (default: 30s)
        add_variation: Add random timing variation for realism (default: True)
    """
    client = mqtt.Client()
    client.tls_set()
    client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)

    print(f"Connecting to MQTT broker at {MQTT_BROKER}:{MQTT_PORT}...")
    client.connect(MQTT_BROKER, MQTT_PORT)
    client.loop_start()

    # Calculate base interval between events
    base_interval = duration_seconds / num_events

    print(f"\nSimulating {num_events} keypresses over {duration_seconds} seconds")
    print(f"Base interval: {base_interval:.3f}s ({60/base_interval:.1f} keys/min = {60/base_interval/5:.1f} WPM)")
    print(f"Variation: {'Enabled' if add_variation else 'Disabled'}\n")

    start_time = time.time()

    for i in range(num_events):
        # Add random variation (±30%) if enabled
        if add_variation:
            variation = random.uniform(0.7, 1.3)
            interval = base_interval * variation
        else:
            interval = base_interval

        # Publish message
        result = client.publish(MQTT_TOPIC, "1")

        if result.rc == mqtt.MQTT_ERR_SUCCESS:
            elapsed = time.time() - start_time
            remaining = num_events - i - 1
            print(f"[{i+1:3d}/{num_events}] Published keypress | Elapsed: {elapsed:5.2f}s | Remaining: {remaining:2d}")
        else:
            print(f"[{i+1:3d}/{num_events}] Failed to publish (error code: {result.rc})")

        # Wait before next event (except for last one)
        if i < num_events - 1:
            time.sleep(interval)

    total_time = time.time() - start_time
    actual_wpm = (num_events / total_time) * 60 / 5

    print(f"\n✓ Completed!")
    print(f"Total time: {total_time:.2f}s")
    print(f"Actual rate: {num_events/total_time:.1f} keys/sec = {actual_wpm:.1f} WPM")

    client.loop_stop()
    client.disconnect()

if __name__ == "__main__":
    import sys

    print("=" * 60)
    print("TYPEWRITER MQTT SIMULATOR")
    print("=" * 60)
    print()

    # Check for mode argument
    if len(sys.argv) > 1 and sys.argv[1] == "--burst":
        # Burst mode (old behavior)
        num_events = int(sys.argv[2]) if len(sys.argv) > 2 else 60
        duration = int(sys.argv[3]) if len(sys.argv) > 3 else 30
        print("Mode: BURST (uniform timing)")
        print()

        try:
            send_burst(num_events=num_events, duration_seconds=duration, add_variation=True)
        except KeyboardInterrupt:
            print("\n\nInterrupted by user")
        except Exception as e:
            print(f"\nError: {e}")

    else:
        # Realistic mode (new default)
        duration_minutes = float(sys.argv[1]) if len(sys.argv) > 1 else 5
        target_cpm = int(sys.argv[2]) if len(sys.argv) > 2 else 100
        print("Mode: REALISTIC TYPING (irregular intervals + pauses)")
        print()

        try:
            send_realistic_typing(duration_minutes=duration_minutes, target_cpm=target_cpm)
        except KeyboardInterrupt:
            print("\n\nInterrupted by user")
        except Exception as e:
            print(f"\nError: {e}")
