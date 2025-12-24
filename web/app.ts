// MQTT Configuration
const MQTT_BROKER = "f961965e3c7c40e08f09ba0349c872c9.s1.eu.hivemq.cloud";
const MQTT_WS_PORT = 8884; // WebSocket port for HiveMQ Cloud
const MQTT_USERNAME = "bridge";
const MQTT_PASSWORD = "@4EShiVAVnRH35H$";
const MQTT_TOPIC = "typewriter/keypress";
const MQTT_KEEPALIVE = 60;

// Metrics interface
interface Metrics {
  wpm: number;
  words: number;
  events: number;
}

// Aggregator class - replicates Python logic
class Aggregator {
  private intervalSeconds: number;
  private events: Date[] = [];

  constructor(intervalSeconds: number) {
    this.intervalSeconds = intervalSeconds;
  }

  addEvent(timestamp?: Date): void {
    if (!timestamp) {
      timestamp = new Date();
    }
    this.events.push(timestamp);
    this.cleanupOldEvents(new Date());
  }

  private cleanupOldEvents(currentTime: Date): void {
    const cutoffTime = new Date(
      currentTime.getTime() - this.intervalSeconds * 1000
    );
    while (this.events.length > 0 && this.events[0] < cutoffTime) {
      this.events.shift();
    }
  }

  getMetrics(): Metrics {
    const currentTime = new Date();
    this.cleanupOldEvents(currentTime);

    if (this.events.length === 0) {
      return { wpm: 0.0, words: 0.0, events: 0 };
    }

    const oldest = this.events[0];
    let timeSpanSeconds = (currentTime.getTime() - oldest.getTime()) / 1000;

    // If we have only one event or very short time span, use the full interval
    if (timeSpanSeconds < 0.1) {
      timeSpanSeconds = this.intervalSeconds;
    }

    if (timeSpanSeconds === 0) {
      return { wpm: 0.0, words: 0.0, events: 0 };
    }

    // Convert events to words (5 events = 1 word)
    const words = this.events.length / 5.0;

    // Convert time span to minutes
    const timeSpanMinutes = timeSpanSeconds / 60.0;

    // Average words per minute = words / time_span_minutes
    const wpm = words / timeSpanMinutes;

    return {
      wpm: wpm,
      words: words,
      events: this.events.length,
    };
  }
}

// Application state
const aggregator60s = new Aggregator(60);
const aggregator10s = new Aggregator(10);
let totalEvents = 0;
let mqttClient: any = null;

// DOM elements
const statusIndicator = document.getElementById("statusIndicator")!;
const statusText = document.getElementById("statusText")!;
const logsContainer = document.getElementById("logsContainer")!;

// Logging function
function log(
  message: string,
  type: "info" | "success" | "error" | "warning" = "info"
): void {
  const timestamp = new Date().toLocaleTimeString();
  const logEntry = document.createElement("div");
  logEntry.className = `log-entry ${type}`;
  logEntry.textContent = `[${timestamp}] ${message}`;
  logsContainer.appendChild(logEntry);
  logsContainer.scrollTop = logsContainer.scrollHeight;

  // Keep only last 50 log entries
  while (logsContainer.children.length > 50) {
    logsContainer.removeChild(logsContainer.firstChild!);
  }
}

// Update UI with metrics
function updateMetrics(): void {
  const metrics60s = aggregator60s.getMetrics();
  const metrics10s = aggregator10s.getMetrics();

  document.getElementById("wpm60")!.textContent = metrics60s.wpm.toFixed(2);
  document.getElementById("words60")!.textContent = metrics60s.words.toFixed(1);
  document.getElementById("events60")!.textContent =
    metrics60s.events.toString();

  document.getElementById("wpm10")!.textContent = metrics10s.wpm.toFixed(2);
  document.getElementById("words10")!.textContent = metrics10s.words.toFixed(1);
  document.getElementById("events10")!.textContent =
    metrics10s.events.toString();

  document.getElementById("totalEvents")!.textContent = totalEvents.toString();
}

// Update connection status
function updateConnectionStatus(connected: boolean): void {
  if (connected) {
    statusIndicator.className = "status-indicator connected";
    statusText.textContent = "Connected";
  } else {
    statusIndicator.className = "status-indicator disconnected";
    statusText.textContent = "Disconnected";
  }
}

// Initialize MQTT connection
async function initMQTT(): Promise<void> {
  const wsUrl = `wss://${MQTT_BROKER}:${MQTT_WS_PORT}/mqtt`;

  log(`Connecting to MQTT broker: ${MQTT_BROKER}:${MQTT_WS_PORT}`, "info");

  try {
    // @ts-ignore - mqtt is loaded from CDN
    mqttClient = mqtt.connect(wsUrl, {
      username: MQTT_USERNAME,
      password: MQTT_PASSWORD,
      clientId: `web-dashboard-${Math.random().toString(16).substr(2, 8)}`,
      keepalive: MQTT_KEEPALIVE,
      reconnectPeriod: 5000,
      connectTimeout: 10000,
    });

    mqttClient.on("connect", () => {
      log(`✓ Connected to MQTT broker`, "success");
      updateConnectionStatus(true);
      mqttClient.subscribe(MQTT_TOPIC, (err: Error | null) => {
        if (err) {
          log(`✗ Failed to subscribe: ${err.message}`, "error");
        } else {
          log(`✓ Subscribed to topic: ${MQTT_TOPIC}`, "success");
        }
      });
    });

    mqttClient.on("message", (topic: string, message: Buffer) => {
      totalEvents++;
      const timestamp = new Date();

      aggregator60s.addEvent(timestamp);
      aggregator10s.addEvent(timestamp);

      updateMetrics();
    });

    mqttClient.on("error", (err: Error) => {
      log(`✗ MQTT error: ${err.message}`, "error");
      updateConnectionStatus(false);
    });

    mqttClient.on("close", () => {
      log(`⚠ Connection closed`, "warning");
      updateConnectionStatus(false);
    });

    mqttClient.on("offline", () => {
      log(`⚠ Client offline`, "warning");
      updateConnectionStatus(false);
    });

    mqttClient.on("reconnect", () => {
      log(`↻ Reconnecting...`, "info");
      updateConnectionStatus(false);
    });
  } catch (error: any) {
    log(`✗ Failed to connect: ${error.message}`, "error");
    updateConnectionStatus(false);
  }
}

// Initialize application
function init(): void {
  log("Typewriter Metrics Dashboard starting...", "info");
  log(`MQTT Broker: ${MQTT_BROKER}:${MQTT_WS_PORT}`, "info");
  log(`MQTT Topic: ${MQTT_TOPIC}`, "info");

  // Update metrics every 500ms for smooth display
  setInterval(updateMetrics, 500);

  // Initialize MQTT connection
  initMQTT();

  // Initial metrics update
  updateMetrics();
}

// Start the application when DOM is ready
if (document.readyState === "loading") {
  document.addEventListener("DOMContentLoaded", init);
} else {
  init();
}
