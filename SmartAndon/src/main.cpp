/**
 * =============================================================================
 *  SMART ANDON SYSTEM - Firmware ESP32
 *  Trạm: ST01 | Dây chuyền: Line 1
 * =============================================================================
 *
 *  Kiến trúc: Máy trạng thái hữu hạn (FSM) 4 trạng thái
 *    NORMAL      -> LED Xanh sáng, còi tắt, LCD "ST01: RUNNING"
 *    WARNING     -> LED Vàng nhấp nháy, còi ngắt quãng nhẹ, LCD "LOW MATERIAL"
 *    EMERGENCY   -> LED Đỏ nhấp nháy dồn dập, còi hú báo động, LCD "MACHINE
 * FAILURE" ACKNOWLEDGED-> Còi tắt, LED Vàng sáng đứng, LCD "MAINTENANCE IN
 * PROGRESS"
 *
 *  Giao thức: MQTT qua broker.hivemq.com:1883
 *  Mô phỏng: Wokwi (VS Code + PlatformIO Extension)
 * =============================================================================
 */

#include <Arduino.h>
#include <WiFi.h>
#include <PubSubClient.h>
#include <Wire.h>
#include <LiquidCrystal_I2C.h>
#include <ArduinoJson.h>
#include <Preferences.h>
#include <string.h>

// =============================================================================
//  CẤU HÌNH MẠNG & MQTT
// =============================================================================
const char *WIFI_SSID = "Wokwi-GUEST"; // WiFi giả lập Wokwi
const char *WIFI_PASSWORD = "";

const char *MQTT_BROKER = "broker.hivemq.com";
const int MQTT_PORT = 1883;

// Topic MQTT theo cấu trúc phân cấp: factory/line/station
const char *TOPIC_STATUS = "andon/factory/line1/station1/status";
const char *TOPIC_COMMAND = "andon/factory/line1/station1/command";

// =============================================================================
//  ĐỊNH NGHĨA CHÂN GPIO
// =============================================================================
// --- Nút nhấn (Active-LOW, sử dụng điện trở kéo lên nội bộ INPUT_PULLUP) ---
const int BTN_FAIL = 14; // Nút báo lỗi máy (Machine Fail)
const int BTN_MAT = 12;  // Nút báo thiếu nguyên liệu (Low Material)
const int BTN_RES = 27;  // Nút reset cục bộ (Local Reset)

// --- LED chỉ thị ---
const int LED_RED = 26;    // LED Đỏ     - Trạng thái EMERGENCY
const int LED_YELLOW = 25; // LED Vàng   - Trạng thái WARNING / ACKNOWLEDGED
const int LED_GREEN = 33;  // LED Xanh   - Trạng thái NORMAL

// --- Buzzer (Còi báo) ---
const int BUZZER = 13;

// =============================================================================
//  KHAI BÁO ĐỐI TƯỢNG
// =============================================================================
LiquidCrystal_I2C lcd(0x27, 16, 2); // LCD I2C, địa chỉ 0x27, 16 cột x 2 hàng
WiFiClient espClient;
PubSubClient mqttClient(espClient);

// Đối tượng lưu trữ NVS bộ nhớ Flash
Preferences preferences;
String currentTechnician = ""; // Tên/Mã kỹ thuật viên tiếp nhận

// Bộ đệm lưu trữ sự cố ngoại tuyến khi rớt mạng (Offline Buffer)
struct OfflineIncident {
  char status[16];
  char issue[24];
  unsigned long timestamp;
};
const int MAX_OFFLINE_BUFFER = 10;
OfflineIncident offlineBuffer[MAX_OFFLINE_BUFFER];
int offlineCount = 0;

void enqueueOfflineIncident(const char *statusStr, const char *issueStr) {
  if (offlineCount < MAX_OFFLINE_BUFFER) {
    strncpy(offlineBuffer[offlineCount].status, statusStr, sizeof(offlineBuffer[offlineCount].status) - 1);
    offlineBuffer[offlineCount].status[sizeof(offlineBuffer[offlineCount].status) - 1] = '\0';
    strncpy(offlineBuffer[offlineCount].issue, issueStr, sizeof(offlineBuffer[offlineCount].issue) - 1);
    offlineBuffer[offlineCount].issue[sizeof(offlineBuffer[offlineCount].issue) - 1] = '\0';
    offlineBuffer[offlineCount].timestamp = (unsigned long)(millis() / 1000);
    offlineCount++;
    Serial.printf("[OFFLINE] Da luu su co vao Flash/RAM buffer: %s (%s) [Tong: %d]\n", statusStr, issueStr, offlineCount);
  }
}

void flushOfflineIncidents() {
  if (!mqttClient.connected() || offlineCount == 0)
    return;
  Serial.printf("[OFFLINE] 🔄 Dang dong bo %d su co ngoai tuyen len Broker...\n", offlineCount);
  for (int i = 0; i < offlineCount; i++) {
    StaticJsonDocument<256> doc;
    doc["station_id"] = "ST01";
    doc["status"] = offlineBuffer[i].status;
    doc["issue_type"] = offlineBuffer[i].issue;
    doc["timestamp"] = offlineBuffer[i].timestamp;
    doc["buffered"] = true; // Cờ đánh dấu bản tin đồng bộ bù
    char buffer[256];
    serializeJson(doc, buffer);
    mqttClient.publish(TOPIC_STATUS, buffer, false);
    Serial.printf("[OFFLINE-TX] %s\n", buffer);
    delay(40);
  }
  offlineCount = 0;
  Serial.println("[OFFLINE] ✅ Da dong bo hoan tat toan bo su co!");
}


// =============================================================================
//  MÁY TRẠNG THÁI (FSM)
// =============================================================================
enum AndonState {
  NORMAL,      // Hoạt động bình thường
  WARNING,     // Cảnh báo (thiếu nguyên liệu)
  EMERGENCY,   // Khẩn cấp (lỗi máy)
  ACKNOWLEDGED // Đã tiếp nhận sự cố, đang bảo trì
};

AndonState currentState = NORMAL;
AndonState previousState =
    NORMAL; // Lưu trạng thái trước để phát hiện chuyển đổi

// =============================================================================
//  BIẾN THỜI GIAN (NON-BLOCKING)
// =============================================================================
unsigned long lastReconnectAttempt = 0;        // Thời điểm thử kết nối lại MQTT
const unsigned long RECONNECT_INTERVAL = 5000; // 5 giây giữa các lần thử

unsigned long lastBlinkTime = 0; // Thời điểm nhấp nháy LED lần cuối
bool blinkState = false;         // Trạng thái bật/tắt LED nhấp nháy

unsigned long lastStatusPublish = 0; // Thời điểm gửi status heartbeat lần cuối
const unsigned long STATUS_INTERVAL = 5000; // Gửi heartbeat mỗi 5 giây (phù hợp với tốc độ mô phỏng Wokwi)

// Chu kỳ nhấp nháy: WARNING chậm hơn EMERGENCY
const unsigned long BLINK_WARNING = 700; // 700ms cho WARNING (nhấp nháy nhẹ)
const unsigned long BLINK_EMERGENCY =
    200; // 200ms cho EMERGENCY (nhấp nháy dồn dập)

// Debounce nút nhấn
unsigned long lastButtonPress = 0;
const unsigned long DEBOUNCE_DELAY = 200; // 200ms chống nhiễu

// =============================================================================
//  HÀM GỬI TRẠNG THÁI QUA MQTT
//  Đóng gói JSON theo Data Contract và publish lên topic status
// =============================================================================
void publishStatus(const char *statusStr, const char *issueStr) {
  if (!mqttClient.connected()) {
    enqueueOfflineIncident(statusStr, issueStr);
    return;
  }

  // Sử dụng StaticJsonDocument để tránh cấp phát bộ nhớ động
  StaticJsonDocument<256> doc;
  doc["station_id"] = "ST01";
  doc["status"] = statusStr;
  doc["issue_type"] = issueStr;
  doc["timestamp"] = (unsigned long)(millis() / 1000); // Giây kể từ khi khởi động
  if (currentTechnician.length() > 0) {
    doc["technician"] = currentTechnician.c_str();
  }

  char buffer[256];
  size_t len = serializeJson(doc, buffer);
  mqttClient.publish(TOPIC_STATUS, buffer, false); // QoS 0, không retain

  Serial.printf("[TX] %s\n", buffer);
}

// =============================================================================
//  TIỆN ÍCH CHUYỂN ĐỔI TIẾNG VIỆT UTF-8 SANG ASCII KHÔNG DẤU CHO LCD 1602
//  HD44780 LCD chỉ hỗ trợ bảng mã ASCII chuẩn. Hàm này loại bỏ dấu tiếng Việt,
//  bỏ phần chức danh trong ngoặc đơn và chuẩn hóa vừa vặn 16 ký tự.
// =============================================================================
String formatTechForLcd(const String &raw) {
  String s = raw;
  // Bỏ phần chức vụ trong ngoặc hoặc gạch nối: "Nguyễn Văn A (Cơ khí)" -> "Nguyễn Văn A"
  int idx = s.indexOf('(');
  if (idx > 0) s = s.substring(0, idx);
  idx = s.indexOf('-');
  if (idx > 0) s = s.substring(0, idx);
  s.trim();

  // Bảng tra thay thế chuỗi UTF-8 tiếng Việt phổ biến
  const char *vnUtf8[] = {
    "à","á","ạ","ả","ã","â","ầ","ấ","ậ","ẩ","ẫ","ă","ằ","ắ","ặ","ẳ","ẵ",
    "À","Á","Ạ","Ả","Ã","Â","Ầ","Ấ","Ậ","Ẩ","Ẫ","Ă","Ằ","Ắ","Ặ","Ẳ","Ẵ",
    "è","é","ẹ","ẻ","ẽ","ê","ề","ế","ệ","ể","ễ",
    "È","É","Ẹ","Ẻ","Ẽ","Ê","Ề","Ế","Ệ","Ể","Ễ",
    "ì","í","ị","ỉ","ĩ",
    "Ì","Í","Ị","Ỉ","Ĩ",
    "ò","ó","ọ","ỏ","õ","ô","ồ","ố","ộ","ổ","ỗ","ơ","ờ","ớ","ợ","ở","ỡ",
    "Ò","Ó","Ọ","Ỏ","Õ","Ô","Ồ","Ố","Ộ","Ổ","Ỗ","Ơ","Ờ","Ớ","Ợ","Ở","Ỡ",
    "ù","ú","ụ","ủ","ũ","ư","ừ","ứ","ự","ử","ữ",
    "Ù","Ú","Ụ","Ủ","Ũ","Ư","Ừ","Ứ","Ự","Ử","Ữ",
    "ỳ","ý","ỵ","ỷ","ỹ",
    "Ỳ","Ý","Ỵ","Ỷ","Ỹ",
    "đ","Đ"
  };
  const char *asciiMap[] = {
    "a","a","a","a","a","a","a","a","a","a","a","a","a","a","a","a","a",
    "A","A","A","A","A","A","A","A","A","A","A","A","A","A","A","A","A",
    "e","e","e","e","e","e","e","e","e","e","e",
    "E","E","E","E","E","E","E","E","E","E","E",
    "i","i","i","i","i",
    "I","I","I","I","I",
    "o","o","o","o","o","o","o","o","o","o","o","o","o","o","o","o","o",
    "O","O","O","O","O","O","O","O","O","O","O","O","O","O","O","O","O",
    "u","u","u","u","u","u","u","u","u","u","u",
    "U","U","U","U","U","U","U","U","U","U","U",
    "y","y","y","y","y",
    "Y","Y","Y","Y","Y",
    "d","D"
  };
  size_t count = sizeof(vnUtf8) / sizeof(vnUtf8[0]);
  for (size_t i = 0; i < count; i++) {
    s.replace(vnUtf8[i], asciiMap[i]);
  }
  return s;
}

// =============================================================================
//  CẬP NHẬT ĐẦU RA (LED, LCD) THEO TRẠNG THÁI
//  Chỉ thiết lập trạng thái tĩnh. Hiệu ứng nhấp nháy xử lý trong loop()
// =============================================================================
void updateOutputs() {
  // Tắt hết LED trước, bật lại theo trạng thái
  digitalWrite(LED_RED, LOW);
  digitalWrite(LED_YELLOW, LOW);
  digitalWrite(LED_GREEN, LOW);
  noTone(BUZZER);

  switch (currentState) {
  case NORMAL:
    // LED Xanh sáng ổn định, còi tắt
    digitalWrite(LED_GREEN, HIGH);
    lcd.clear();
    lcd.setCursor(0, 0);
    lcd.print("ST01: RUNNING   ");
    lcd.setCursor(0, 1);
    lcd.print("Line 1 - Normal ");
    break;

  case WARNING:
    // LED Vàng nhấp nháy (xử lý trong loop), còi ngắt quãng
    lcd.clear();
    lcd.setCursor(0, 0);
    lcd.print("!! CANH BAO !!  ");
    lcd.setCursor(0, 1);
    lcd.print("LOW MATERIAL    ");
    break;

  case EMERGENCY:
    // LED Đỏ nhấp nháy dồn dập (xử lý trong loop), còi hú liên tục
    lcd.clear();
    lcd.setCursor(0, 0);
    lcd.print("*** KHAN CAP ***");
    lcd.setCursor(0, 1);
    lcd.print("MACHINE FAILURE!");
    break;

  case ACKNOWLEDGED:
    // LED Vàng sáng đứng yên, còi TẮT ngay
    digitalWrite(LED_YELLOW, HIGH);
    lcd.clear();
    lcd.setCursor(0, 0);
    lcd.print("DA TIEP NHAN    ");
    lcd.setCursor(0, 1);
    if (currentTechnician.length() > 0) {
      String asciiTech = formatTechForLcd(currentTechnician);
      String line = "KT: " + asciiTech;
      while (line.length() < 16) line += " ";
      lcd.print(line.substring(0, 16));
    } else {
      lcd.print("DANG BAO TRI... ");
    }
    break;
  }
}

// =============================================================================
//  XỬ LÝ CHUYỂN TRẠNG THÁI
//  Gọi khi trạng thái thay đổi: cập nhật đầu ra + gửi MQTT
// =============================================================================
void changeState(AndonState newState, const char *statusStr,
                 const char *issueStr) {
  if (newState == currentState)
    return; // Không làm gì nếu trạng thái không đổi

  previousState = currentState;
  currentState = newState;

  // Bảo toàn trạng thái vào NVS Flash để khôi phục khi mất điện
  preferences.putInt("fsm_state", (int)currentState);

  Serial.printf("[FSM] %d -> %d\n", previousState, currentState);

  updateOutputs();
  publishStatus(statusStr, issueStr);
}

// =============================================================================
//  CALLBACK NHẬN LỆNH MQTT TỪ WEB DASHBOARD
//  Xử lý lệnh ACKNOWLEDGE và RESET
// =============================================================================
void onMqttMessage(char *topic, byte *payload, unsigned int length) {
  // Parse JSON payload
  StaticJsonDocument<256> doc;
  DeserializationError err = deserializeJson(doc, payload, length);

  if (err) {
    Serial.printf("[RX] Loi parse JSON: %s\n", err.c_str());
    return;
  }

  const char *cmd = doc["command"].as<const char *>();
  const char *stationId = doc["station_id"].as<const char *>();
  const char *tech = doc["technician"].as<const char *>();

  // Kiểm tra đúng trạm ST01
  if (!cmd || !stationId || strcmp(stationId, "ST01") != 0) {
    Serial.println("[RX] Bo qua: sai station_id hoac thieu truong");
    return;
  }

  Serial.printf("[RX] Lenh: %s cho tram: %s\n", cmd, stationId);

  // Xử lý lệnh ACKNOWLEDGE: chỉ khi đang ở WARNING hoặc EMERGENCY
  if (strcmp(cmd, "ACKNOWLEDGE") == 0) {
    if (currentState == WARNING || currentState == EMERGENCY) {
      if (tech && strlen(tech) > 0) {
        currentTechnician = String(tech);
      } else {
        currentTechnician = "KT. VIEN";
      }
      changeState(ACKNOWLEDGED, "ACKNOWLEDGED", "IN_REPAIR");
      Serial.printf("[FSM] -> ACKNOWLEDGED boi: %s (Coi tat, LED Vang sang dung)\n", currentTechnician.c_str());
    } else {
      Serial.println("[FSM] Bo qua ACK: khong o trang thai canh bao/khan cap");
    }
  }
  // Xử lý lệnh RESET: đưa về NORMAL từ bất kỳ trạng thái nào
  else if (strcmp(cmd, "RESET") == 0) {
    currentTechnician = "";
    changeState(NORMAL, "NORMAL", "NONE");
    Serial.println("[FSM] -> NORMAL: He thong da reset hoan tat");
  }
}

// =============================================================================
//  KẾT NỐI WIFI (BLOCKING LẦN ĐẦU, NON-BLOCKING SAU ĐÓ)
// =============================================================================
void setupWiFi() {
  Serial.println("\n[WiFi] Dang ket noi...");
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);

  // Chờ kết nối lần đầu (cho phép blocking vì hệ thống chưa sẵn sàng)
  int attempts = 0;
  while (WiFi.status() != WL_CONNECTED && attempts < 50) {
    delay(200);
    Serial.print(".");
    attempts++;
  }

  if (WiFi.status() == WL_CONNECTED) {
    Serial.printf("\n[WiFi] Da ket noi! IP: %s\n",
                  WiFi.localIP().toString().c_str());
  } else {
    Serial.println("\n[WiFi] Khong ket noi duoc, se thu lai...");
  }
}

// =============================================================================
//  KẾT NỐI LẠI MQTT (NON-BLOCKING)
//  Tránh dùng while(delay()) chặn CPU
// =============================================================================
bool reconnectMQTT() {
  // Tạo Client ID ngẫu nhiên tránh xung đột trên broker công cộng
  String clientId = "ESP32-ANDON-ST01-" + String(random(0xFFFF), HEX);

  Serial.printf("[MQTT] Dang ket noi voi ID: %s...\n", clientId.c_str());

  // Di chúc LWT (Last Will and Testament): Thông báo tức thì khi phần cứng mất nguồn / mất kết nối
  const char *lwtPayload = "{\"station_id\":\"ST01\",\"status\":\"OFFLINE\",\"issue_type\":\"HARDWARE_DISCONNECTED\",\"timestamp\":0}";

  if (mqttClient.connect(clientId.c_str(), TOPIC_STATUS, 1, false, lwtPayload)) {
    Serial.println("[MQTT] Da ket noi broker thanh cong (da dang ky LWT)!");

    // Subscribe vào topic nhận lệnh từ Web Dashboard
    mqttClient.subscribe(TOPIC_COMMAND, 0);
    Serial.printf("[MQTT] Subscribed: %s\n", TOPIC_COMMAND);

    // Đồng bộ ngay các bản tin sự cố đã lưu trong bộ đệm khi mất mạng
    flushOfflineIncidents();

    // Gửi trạng thái hiện tại ngay sau khi kết nối
    const char *statusStr = "NORMAL";
    const char *issueStr = "NONE";
    switch (currentState) {
    case NORMAL:
      statusStr = "NORMAL";
      issueStr = "NONE";
      break;
    case WARNING:
      statusStr = "WARNING";
      issueStr = "MATERIAL_LOW";
      break;
    case EMERGENCY:
      statusStr = "EMERGENCY";
      issueStr = "MACHINE_FAIL";
      break;
    case ACKNOWLEDGED:
      statusStr = "ACKNOWLEDGED";
      issueStr = "IN_REPAIR";
      break;
    }
    publishStatus(statusStr, issueStr);

    return true;
  }

  Serial.printf("[MQTT] That bai, ma loi: %d\n", mqttClient.state());
  return false;
}

// =============================================================================
//  QUÉT NÚT NHẤN (DEBOUNCE BẰNG MILLIS - NON-BLOCKING)
// =============================================================================
void scanButtons() {
  unsigned long now = millis();

  // Chống nhiễu: bỏ qua nếu nhấn quá nhanh
  if (now - lastButtonPress < DEBOUNCE_DELAY)
    return;

  // --- BTN_FAIL (GPIO 14): Báo lỗi máy -> EMERGENCY ---
  if (digitalRead(BTN_FAIL) == LOW && currentState != EMERGENCY) {
    lastButtonPress = now;
    changeState(EMERGENCY, "EMERGENCY", "MACHINE_FAIL");
    Serial.println("[BTN] MACHINE FAIL -> EMERGENCY");
  }

  // --- BTN_MAT (GPIO 12): Thiếu nguyên liệu -> WARNING ---
  // Chỉ kích hoạt khi đang NORMAL (tránh ghi đè EMERGENCY)
  if (digitalRead(BTN_MAT) == LOW && currentState == NORMAL) {
    lastButtonPress = now;
    changeState(WARNING, "WARNING", "MATERIAL_LOW");
    Serial.println("[BTN] LOW MATERIAL -> WARNING");
  }

  // --- BTN_RES (GPIO 27): Reset cục bộ -> NORMAL ---
  if (digitalRead(BTN_RES) == LOW && currentState != NORMAL) {
    lastButtonPress = now;
    changeState(NORMAL, "NORMAL", "NONE");
    Serial.println("[BTN] LOCAL RESET -> NORMAL");
  }
}

// =============================================================================
//  HIỆU ỨNG NHẤP NHÁY LED & CÒI (NON-BLOCKING)
//  Sử dụng millis() thay vì delay() để không chặn CPU
// =============================================================================
void handleBlinkEffects() {
  unsigned long now = millis();
  unsigned long blinkInterval;

  // Xác định chu kỳ nhấp nháy theo trạng thái
  if (currentState == EMERGENCY) {
    blinkInterval = BLINK_EMERGENCY; // 200ms - nhấp nháy dồn dập
  } else if (currentState == WARNING) {
    blinkInterval = BLINK_WARNING; // 700ms - nhấp nháy nhẹ nhàng
  } else {
    return; // NORMAL và ACKNOWLEDGED không nhấp nháy
  }

  if (now - lastBlinkTime >= blinkInterval) {
    lastBlinkTime = now;
    blinkState = !blinkState;

    if (currentState == EMERGENCY) {
      // LED Đỏ nhấp nháy + còi hú tần số cao (1200Hz)
      digitalWrite(LED_RED, blinkState ? HIGH : LOW);
      if (blinkState) {
        tone(BUZZER, 1200); // Tần số cao = báo động khẩn
      } else {
        noTone(BUZZER);
      }
    } else if (currentState == WARNING) {
      // LED Vàng nhấp nháy + còi tần số thấp (600Hz)
      digitalWrite(LED_YELLOW, blinkState ? HIGH : LOW);
      if (blinkState) {
        tone(BUZZER, 600); // Tần số thấp = cảnh báo nhẹ
      } else {
        noTone(BUZZER);
      }
    }
  }
}

// =============================================================================
//  HEARTBEAT: Gửi trạng thái định kỳ để Backend/Web cập nhật
// =============================================================================
void handleHeartbeat() {
  unsigned long now = millis();

  if (mqttClient.connected() && (now - lastStatusPublish >= STATUS_INTERVAL)) {
    lastStatusPublish = now;

    const char *statusStr = "NORMAL";
    const char *issueStr = "NONE";
    switch (currentState) {
    case NORMAL:
      statusStr = "NORMAL";
      issueStr = "NONE";
      break;
    case WARNING:
      statusStr = "WARNING";
      issueStr = "MATERIAL_LOW";
      break;
    case EMERGENCY:
      statusStr = "EMERGENCY";
      issueStr = "MACHINE_FAIL";
      break;
    case ACKNOWLEDGED:
      statusStr = "ACKNOWLEDGED";
      issueStr = "IN_REPAIR";
      break;
    }
    publishStatus(statusStr, issueStr);
  }
}

// =============================================================================
//  SETUP - Khởi tạo một lần khi ESP32 bật nguồn
// =============================================================================
void setup() {
  Serial.begin(115200);
  Serial.println("\n========================================");
  Serial.println("  SMART ANDON SYSTEM - ST01 / Line 1");
  Serial.println("  Firmware v2.0 - Industrial IoT");
  Serial.println("========================================\n");

  // --- Cấu hình chân GPIO ---
  pinMode(BTN_FAIL, INPUT_PULLUP); // Điện trở kéo lên nội bộ
  pinMode(BTN_MAT, INPUT_PULLUP);
  pinMode(BTN_RES, INPUT_PULLUP);

  pinMode(LED_RED, OUTPUT);
  pinMode(LED_YELLOW, OUTPUT);
  pinMode(LED_GREEN, OUTPUT);
  pinMode(BUZZER, OUTPUT);

  // --- Khởi tạo LCD I2C ---
  lcd.init();
  lcd.backlight();
  lcd.setCursor(0, 0);
  lcd.print("SMART ANDON v2.0");
  lcd.setCursor(0, 1);
  lcd.print("Khoi dong...    ");

  // --- Kết nối WiFi ---
  setupWiFi();

  // --- Cấu hình MQTT ---
  mqttClient.setServer(MQTT_BROKER, MQTT_PORT);
  mqttClient.setCallback(onMqttMessage);
  mqttClient.setBufferSize(512); // Tăng buffer cho JSON payload
  mqttClient.setKeepAlive(90);   // KeepAlive 90s chống timeout broker do Wokwi chạy ở 30-40% tốc độ thực
  mqttClient.setSocketTimeout(15);

  // --- Khởi tạo bộ nhớ NVS (Preferences) & Khôi phục sự cố sau cúp điện ---
  preferences.begin("andon", false);
  int savedState = preferences.getInt("fsm_state", NORMAL);
  if (savedState == EMERGENCY) {
    currentState = EMERGENCY;
    Serial.println("[NVS] ⚠️ Phat hien su co chua giai quyet: Khoi phuc EMERGENCY sau mat dien!");
  } else if (savedState == WARNING) {
    currentState = WARNING;
    Serial.println("[NVS] ⚠️ Phat hien su co chua giai quyet: Khoi phuc WARNING sau mat dien!");
  } else {
    currentState = NORMAL;
  }
  updateOutputs();

  Serial.println("[SETUP] He thong san sang!\n");
}

// =============================================================================
//  LOOP - Vòng lặp chính (NON-BLOCKING hoàn toàn)
// =============================================================================
void loop() {
  // --- 1. Quản lý kết nối MQTT (non-blocking reconnect) ---
  if (!mqttClient.connected()) {
    unsigned long now = millis();
    if (now - lastReconnectAttempt >= RECONNECT_INTERVAL) {
      lastReconnectAttempt = now;
      reconnectMQTT();
    }
  } else {
    // Xử lý gói tin MQTT đến (gọi callback nếu có)
    mqttClient.loop();
  }

  // --- 2. Quét nút nhấn vật lý (debounce non-blocking) ---
  scanButtons();

  // --- 3. Hiệu ứng nhấp nháy LED & còi (non-blocking) ---
  handleBlinkEffects();

  // --- 4. Gửi heartbeat trạng thái định kỳ ---
  handleHeartbeat();
}