#include <ESP8266WiFi.h>
#include <ESPPubSubClientWrapper.h>

#ifndef STASSID
#define STASSID "moto g(8) plus 8364"
#define STAPSK "xaboobs0mishkabear"
#endif


// Public MQTT broker for testing
// Other options: "test.mosquitto.org", "mqtt.eclipseprojects.io"
const char* my_mqtt = "f961965e3c7c40e08f09ba0349c872c9.s1.eu.hivemq.cloud"; //"7.tcp.eu.ngrok.io";
const int my_port = 8883; //14747;
const char* mqtt_server = "broker.hivemq.com";
const int port = 1883;  // Standard MQTT port (non-secure)
const char* user = "microphone";
const char* pass = "Qu0!$OTegEh8CRT7";

ESPPubSubClientWrapper client(my_mqtt, my_port);


// void on(byte r, byte g, byte b)
// {
//   digitalWrite(RED, r);
//   digitalWrite(GREEN, g);
//   digitalWrite(BLUE, b);
// }


#define RED D5
#define GREEN D6
#define BLUE D7
#define MIC D4
volatile int detect = false;
volatile bool wifi_ok = false;
volatile bool mqtt_ok = false;

ICACHE_RAM_ATTR void handleInterrupt() {
  detect = true;
}

void setup() {
  Serial.begin(115200);

  WiFi.mode(WIFI_STA);
  // WiFi.begin(STASSID, STAPSK);
  Serial.print("\nConnecting to ");
  Serial.println(STASSID);
  while (WiFi.status() != WL_CONNECTED)
  {
    Serial.print('.');
    delay(500);
  }
  wifi_ok = true;
  Serial.println();
  Serial.print("connected, address=");
  Serial.println(WiFi.localIP());
  pinMode(RED, OUTPUT);
  pinMode(GREEN, OUTPUT);
  pinMode(BLUE, OUTPUT);
  pinMode(MIC, INPUT); // Use INPUT here with the EXTERNAL pull-down resistor

  // Use CHANGE mode to see if it triggers at all, regardless of RISING/FALLING issues
  attachInterrupt(digitalPinToInterrupt(MIC), handleInterrupt, RISING);
  Serial.println("Setup Complete. Waiting for interrupt...");
  client.on("typewriter/test", callbackEcho);
  client.onConnect(connected);
  client.onConnectFail(connectionFailed);
  client.connect("microphone", user, pass);
}

void loop() {
  client.loop();
  if (wifi_ok) {
    digitalWrite(RED, HIGH);
  } else {
    digitalWrite(RED, LOW);
  }
  if (mqtt_ok) {
    digitalWrite(GREEN, HIGH);
  } else {
    digitalWrite(GREEN, LOW);
  }
  if (detect) {
    digitalWrite(BLUE, HIGH);
    Serial.println("Interrupt triggered!");
    // if (client.connected()) {
      client.publish_waitConnected("typewriter/keypress", "1");
      Serial.println("Published message to MQTT broker");
    // } else {
      // Serial.println("Not connected to MQTT broker");
    // }
    // In a real scenario, you'd add a short debounce mechanism here
    // or a simple delay before clearing the flag for visual confirmation.
    delay(50); // Small delay to see the LED flash
    digitalWrite(BLUE, LOW);
    detect = false;
  }
  yield();
}

void callbackEcho(char* topic, char * payload) {
  Serial.println("\r\nMessage received");
  if (payload)
  {
    Serial.printf("Payload-len=%d, Payload=\"%s\"\r\n", strlen(payload), payload);
  }
  else
    Serial.println("Payload is NULL.");
}

bool connected(uint16_t s) {
  Serial.println("Connected to MQTT broker");
  client.println();
  mqtt_ok = true;
  return true;
}

bool connectionFailed(uint16_t) {
  Serial.println("Connection failed to MQTT broker");
  mqtt_ok = false;
  return true;
}
