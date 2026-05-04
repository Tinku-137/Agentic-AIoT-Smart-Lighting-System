#include <Arduino.h>
#include <WiFi.h>
#include <WiFiClientSecure.h>
#include <PubSubClient.h>
#include <DHT.h>
#include <ArduinoJson.h>

#define PIR_PIN  27
#define DHT_PIN   4
#define LED_PIN   2
#define DHTTYPE  DHT22

const char* WIFI_SSID = "Wokwi-GUEST";
const char* WIFI_PASS = "";

const char* MQTT_BROKER = "b89840b25a1a4ec595b4f31d1b09fea3.s1.eu.hivemq.cloud";
const int   MQTT_PORT   = 8883;
const char* MQTT_USER   = "Pragyatmika";
const char* MQTT_PASS   = "Pragyatmika1";

const char* TOPIC_PUB = "home/sensors/environment";
const char* TOPIC_SUB = "home/actuators/light";

WiFiClientSecure espClient;
PubSubClient     mqtt(espClient);
DHT              dht(DHT_PIN, DHTTYPE);
unsigned long    lastPublish = 0;

void onMessage(char* topic, byte* payload, unsigned int len) {
  String msg = "";
  for (unsigned int i = 0; i < len; i++) msg += (char)payload[i];
  Serial.println("[MQTT IN] " + msg);

  DynamicJsonDocument doc(256);
  deserializeJson(doc, msg);

  String cmd        = doc["command"].as<String>();
  int    brightness = doc["brightness"] | 0;

  if (cmd == "ON") {
    int pwm = map(brightness, 0, 100, 0, 255);
    analogWrite(LED_PIN, pwm);
    Serial.printf("[LED] ON  brightness=%d%%  PWM=%d\n", brightness, pwm);
  } else {
    analogWrite(LED_PIN, 0);
    Serial.println("[LED] OFF");
  }
}

void connectWiFi() {
  Serial.print("[WiFi] Connecting");
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  while (WiFi.status() != WL_CONNECTED) {
    delay(500); Serial.print(".");
  }
  Serial.println(" connected!");
}

void connectMQTT() {
  espClient.setInsecure();
  mqtt.setServer(MQTT_BROKER, MQTT_PORT);
  mqtt.setCallback(onMessage);
  mqtt.setBufferSize(512);

  while (!mqtt.connected()) {
    Serial.print("[MQTT] Connecting...");
    String id = "WokwiESP32-" + String(random(0xffff), HEX);
    if (mqtt.connect(id.c_str(), MQTT_USER, MQTT_PASS)) {
      Serial.println(" connected!");
      mqtt.subscribe(TOPIC_SUB);
      Serial.println("[MQTT] Subscribed to home/actuators/light");
    } else {
      Serial.printf(" failed rc=%d  retry in 3s\n", mqtt.state());
      delay(3000);
    }
  }
}

void setup() {
  Serial.begin(115200);
  pinMode(PIR_PIN, INPUT);
  pinMode(LED_PIN, OUTPUT);
  analogWrite(LED_PIN, 0);
  dht.begin();
  connectWiFi();
  connectMQTT();
}

void loop() {
  if (!mqtt.connected()) connectMQTT();
  mqtt.loop();

  if (millis() - lastPublish >= 5000) {
    lastPublish = millis();

    int   motion = digitalRead(PIR_PIN);
    float temp   = dht.readTemperature();
    float hum    = dht.readHumidity();

    if (isnan(temp) || isnan(hum)) {
      Serial.println("[DHT] Read failed");
      return;
    }

    DynamicJsonDocument doc(256);
    doc["motion"]      = motion;
    doc["temperature"] = temp;
    doc["humidity"]    = hum;

    char buf[256];
    serializeJson(doc, buf);
    mqtt.publish(TOPIC_PUB, buf);
    Serial.print("[MQTT OUT] "); Serial.println(buf);
  }
}