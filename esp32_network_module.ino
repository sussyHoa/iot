#include <WiFi.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>

// 1. Cấu hình WiFi (Dùng WiFi mặc định của Wokwi)
const char* ssid = "Wokwi-GUEST";
const char* password = "";

// 2. Cấu hình Broker MQTT
const char* mqtt_server = "broker.hivemq.com";
const int mqtt_port = 1883;

// 3. Danh sách Topic
const char* TOPIC_STATUS  = "andon/factory/line1/station1/status";
const char* TOPIC_COMMAND = "andon/factory/line1/station1/command";

WiFiClient espClient;
PubSubClient mqttClient(espClient);

// Biến quản lý thời gian kết nối lại (Non-blocking timer)
unsigned long lastReconnectAttempt = 0;

// Các cờ lệnh nhận từ Web (Dành cho Người 1 đọc và xử lý FSM)
volatile bool cmdAcknowledge = false;
volatile bool cmdReset = false;

// Hàm callback: Được kích hoạt tự động khi Web gửi lệnh xuống topic COMMAND
void onMqttMessage(char* topic, byte* payload, unsigned int length) {
  StaticJsonDocument<256> doc;
  DeserializationError error = deserializeJson(doc, payload, length);

  if (error) {
    Serial.print("[MQTT] Lỗi parse JSON: ");
    Serial.println(error.c_str());
    return;
  }

  const char* command = doc["command"];
  Serial.print("[MQTT] Nhận lệnh từ Web: ");
  Serial.println(command);

  // Bật cờ tương ứng để tầng Firmware của Người 1 xử lý
  if (strcmp(command, "ACKNOWLEDGE") == 0) {
    cmdAcknowledge = true;
  } else if (strcmp(command, "RESET") == 0) {
    cmdReset = true;
  }
}

// Khởi tạo mạng ban đầu
void setupNetwork() {
  Serial.println("\n[WiFi] Đang kết nối WiFi...");
  WiFi.begin(ssid, password);

  // Chờ kết nối WiFi trong setup (chỉ chạy 1 lần khi khởi động)
  while (WiFi.status() != WL_CONNECTED) {
    delay(300);
    Serial.print(".");
  }
  Serial.println("\n[WiFi] Đã kết nối thành công! IP: " + WiFi.localIP().toString());

  // Cấu hình MQTT client
  mqttClient.setServer(mqtt_server, mqtt_port);
  mqttClient.setCallback(onMqttMessage);
}

// Hàm kết nối lại không làm treo hệ thống (Non-blocking)
boolean reconnectMqtt() {
  String clientId = "ESP32-Andon-ST01-" + String(random(0xffff), HEX);
  if (mqttClient.connect(clientId.c_str())) {
    Serial.println("[MQTT] Đã kết nối Broker!");
    // Đăng ký nhận lệnh từ Web
    mqttClient.subscribe(TOPIC_COMMAND);
    return true;
  }
  Serial.print("[MQTT] Kết nối thất bại, rc=");
  Serial.println(mqttClient.state());
  return false;
}

// Hàm gửi sự cố lên Broker (Người 1 sẽ gọi hàm này khi nút được bấm)
void publishAndonStatus(const char* status, const char* issue_type) {
  if (!mqttClient.connected()) {
    Serial.println("[MQTT] Chưa kết nối Broker, không thể gửi tin!");
    return;
  }

  StaticJsonDocument<200> doc;
  doc["station_id"] = "ST01";
  doc["status"] = status;          // "NORMAL", "WARNING", "EMERGENCY", "ACKNOWLEDGED"
  doc["issue_type"] = issue_type;  // "NONE", "MACHINE_FAIL", "MATERIAL_LOW", "QUALITY_ISSUE"
  doc["timestamp"] = millis();     // Uptime tính bằng ms

  char jsonBuffer[256];
  serializeJson(doc, jsonBuffer);

  mqttClient.publish(TOPIC_STATUS, jsonBuffer);
  Serial.print("[MQTT] Đã gửi sự cố: ");
  Serial.println(jsonBuffer);
}

// Hàm duy trì mạng, đặt trong loop()
void handleNetwork() {
  // Kiểm tra WiFi, nếu mất thì không thử MQTT
  if (WiFi.status() != WL_CONNECTED) {
    return;
  }

  // Tự động kết nối lại MQTT mỗi 5 giây nếu bị rớt kết nối
  if (!mqttClient.connected()) {
    unsigned long now = millis();
    if (now - lastReconnectAttempt > 5000) {
      lastReconnectAttempt = now;
      if (reconnectMqtt()) {
        lastReconnectAttempt = 0;
      }
    }
  } else {
    // Xử lý gói tin đến và duy trì keep-alive
    mqttClient.loop();
  }
}

// ==========================================
// CÁC HÀM ARDUINO CHÍNH
// ==========================================
void setup() {
  Serial.begin(115200);
  setupNetwork();
}

void loop() {
  // 1. Duy trì mạng chạy ngầm
  handleNetwork();

  // 2. Kiểm tra nếu có lệnh từ Web (Demo cho Người 1 thấy cách dùng)
  if (cmdAcknowledge) {
    cmdAcknowledge = false;
    Serial.println("-> [Firmware Action] Đã nhận lệnh ACK: Tắt còi, chuyển LED vàng!");
    // Người 1 sẽ chèn code điều khiển LED/Buzzer vào đây
  }

  if (cmdReset) {
    cmdReset = false;
    Serial.println("-> [Firmware Action] Đã nhận lệnh RESET: Chuyển LED xanh (Hoạt động bình thường)!");
    // Người 1 sẽ chèn code reset FSM vào đây
  }
}