/**
 * =============================================================================
 *  SMART ANDON SYSTEM - Firmware ESP32 (Multi-Station Edition - Giai đoạn 2)
 *  Quản lý Đa trạm: ST01 (Cấp phôi) | ST02 (Gia công CNC) | ST03 (Đóng gói)
 *  Dây chuyền: Line 1
 * =============================================================================
 *
 *  Kiến trúc: Máy trạng thái hữu hạn (FSM) 4 trạng thái độc lập cho từng trạm:
 *    NORMAL       -> LED Xanh sáng, còi tắt, LCD "ST0x: RUNNING"
 *    WARNING      -> LED Vàng nhấp nháy, còi ngắt quãng nhẹ, LCD "LOW MATERIAL"
 *    EMERGENCY    -> LED Đỏ nhấp nháy dồn dập, còi hú báo động, LCD "MACHINE FAILURE!"
 *    ACKNOWLEDGED -> Còi tắt, LED Vàng sáng đứng, LCD "KT: <Ten KTV>"
 *
 *  Nút bấm vật lý trên Wokwi:
 *    - GPIO 14 (Đỏ)   : Báo lỗi máy (MACHINE FAIL -> EMERGENCY) cho trạm đang chọn
 *    - GPIO 12 (Cam)  : Báo thiếu liệu (LOW MATERIAL -> WARNING) cho trạm đang chọn
 *    - GPIO 27 (Xanh) : Reset cục bộ (LOCAL RESET -> NORMAL) cho trạm đang chọn
 *    - GPIO 32 (Lam)  : Chuyển đổi trạm đang thao tác (ST01 -> ST02 -> ST03 -> ST01)
 *
 *  Giao thức: MQTT qua broker.hivemq.com:1883 (Wildcard command subscription)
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
//  CẤU HÌNH MẠNG & MQTT ĐA TRẠM
// =============================================================================
const char *WIFI_SSID = "Wokwi-GUEST";
const char *WIFI_PASSWORD = "";

const char *MQTT_BROKER = "broker.hivemq.com";
const int MQTT_PORT = 1883;

// Số lượng trạm quản lý trên Dây chuyền Line 1
const int NUM_STATIONS = 3;

const char *STATION_IDS[NUM_STATIONS] = {"ST01", "ST02", "ST03"};
const char *STATION_NAMES[NUM_STATIONS] = {
  "Line1 - Cap Phoi",
  "Line1 - May CNC ",
  "Line1 - Dong Goi"
};

const char *TOPICS_STATUS[NUM_STATIONS] = {
  "andon/factory/line1/station1/status",
  "andon/factory/line1/station2/status",
  "andon/factory/line1/station3/status"
};

// Topic Wildcard nhận lệnh điều khiển cho mọi trạm trên Line 1
const char *TOPIC_COMMAND_WILDCARD = "andon/factory/line1/+/command";

// =============================================================================
//  ĐỊNH NGHĨA CHÂN GPIO
// =============================================================================
// --- Nút nhấn (Active-LOW, sử dụng điện trở kéo lên nội bộ INPUT_PULLUP) ---
const int BTN_FAIL = 14; // Nút Đỏ   : Báo lỗi máy (Machine Fail)
const int BTN_MAT  = 12; // Nút Cam  : Báo thiếu nguyên liệu (Low Material)
const int BTN_RES  = 27; // Nút Xanh : Reset cục bộ (Local Reset)
const int BTN_STA  = 32; // Nút Lam  : Chuyển đổi trạm ST01 -> ST02 -> ST03

// --- LED chỉ thị ---
const int LED_RED    = 26; // LED Đỏ   - Trạng thái EMERGENCY
const int LED_YELLOW = 25; // LED Vàng - Trạng thái WARNING / ACKNOWLEDGED
const int LED_GREEN  = 33; // LED Xanh - Trạng thái NORMAL

// --- Buzzer (Còi báo) ---
const int BUZZER = 13;

// =============================================================================
//  MÁY TRẠNG THÁI (FSM) & DỮ LIỆU ĐA TRẠM
// =============================================================================
enum AndonState {
  NORMAL,       // Hoạt động bình thường
  WARNING,      // Cảnh báo (thiếu nguyên liệu)
  EMERGENCY,    // Khẩn cấp (lỗi máy)
  ACKNOWLEDGED  // Đã tiếp nhận sự cố, đang bảo trì
};

struct StationContext {
  const char *id;
  const char *lineDesc;
  const char *topicStatus;
  const char *nvsKey;
  AndonState state;
  String technician;
};

StationContext stations[NUM_STATIONS] = {
  {"ST01", "Line1 - Cap Phoi", "andon/factory/line1/station1/status", "fsm_st01", NORMAL, ""},
  {"ST02", "Line1 - May CNC ", "andon/factory/line1/station2/status", "fsm_st02", NORMAL, ""},
  {"ST03", "Line1 - Dong Goi", "andon/factory/line1/station3/status", "fsm_st03", NORMAL, ""}
};

// Chỉ số trạm đang được chọn để hiển thị LCD / LED / Bấm nút trên Wokwi (0: ST01, 1: ST02, 2: ST03)
int activeIdx = 0;

// =============================================================================
//  KHAI BÁO ĐỐI TƯỢNG & BỘ ĐỆM NGOẠI TUYẾN
// =============================================================================
LiquidCrystal_I2C lcd(0x27, 16, 2);
WiFiClient espClient;
PubSubClient mqttClient(espClient);
Preferences preferences;

struct OfflineIncident {
  int stationIdx;
  char status[16];
  char issue[24];
  unsigned long timestamp;
};
const int MAX_OFFLINE_BUFFER = 15;
OfflineIncident offlineBuffer[MAX_OFFLINE_BUFFER];
int offlineCount = 0;

void enqueueOfflineIncident(int stIdx, const char *statusStr, const char *issueStr) {
  if (offlineCount < MAX_OFFLINE_BUFFER) {
    offlineBuffer[offlineCount].stationIdx = stIdx;
    strncpy(offlineBuffer[offlineCount].status, statusStr, sizeof(offlineBuffer[offlineCount].status) - 1);
    offlineBuffer[offlineCount].status[sizeof(offlineBuffer[offlineCount].status) - 1] = '\0';
    strncpy(offlineBuffer[offlineCount].issue, issueStr, sizeof(offlineBuffer[offlineCount].issue) - 1);
    offlineBuffer[offlineCount].issue[sizeof(offlineBuffer[offlineCount].issue) - 1] = '\0';
    offlineBuffer[offlineCount].timestamp = (unsigned long)(millis() / 1000);
    offlineCount++;
    Serial.printf("[OFFLINE] Da luu su co tram %s vao buffer: %s (%s) [Tong: %d]\n",
                  stations[stIdx].id, statusStr, issueStr, offlineCount);
  }
}

void flushOfflineIncidents() {
  if (!mqttClient.connected() || offlineCount == 0)
    return;
  Serial.printf("[OFFLINE] Dang dong bo %d su co ngoai tuyen len Broker...\n", offlineCount);
  for (int i = 0; i < offlineCount; i++) {
    int stIdx = offlineBuffer[i].stationIdx;
    StaticJsonDocument<256> doc;
    doc["station_id"] = stations[stIdx].id;
    doc["status"] = offlineBuffer[i].status;
    doc["issue_type"] = offlineBuffer[i].issue;
    doc["timestamp"] = offlineBuffer[i].timestamp;
    doc["buffered"] = true;
    char buffer[256];
    serializeJson(doc, buffer);
    mqttClient.publish(stations[stIdx].topicStatus, buffer, false);
    Serial.printf("[OFFLINE-TX] %s\n", buffer);
    delay(40);
  }
  offlineCount = 0;
  Serial.println("[OFFLINE] Da dong bo hoan tat toan bo su co!");
}

// =============================================================================
//  BIẾN THỜI GIAN (NON-BLOCKING)
// =============================================================================
unsigned long lastReconnectAttempt = 0;
const unsigned long RECONNECT_INTERVAL = 5000;

unsigned long lastBlinkTime = 0;
bool blinkState = false;

unsigned long lastStatusPublish = 0;
const unsigned long STATUS_INTERVAL = 5000;

const unsigned long BLINK_WARNING = 700;
const unsigned long BLINK_EMERGENCY = 200;

unsigned long lastButtonPress = 0;
const unsigned long DEBOUNCE_DELAY = 200;

// =============================================================================
//  HÀM GỬI TRẠNG THÁI CỦA 1 TRẠM QUA MQTT
// =============================================================================
void publishStationStatus(int stIdx, const char *statusStr, const char *issueStr) {
  if (stIdx < 0 || stIdx >= NUM_STATIONS)
    return;

  if (!mqttClient.connected()) {
    enqueueOfflineIncident(stIdx, statusStr, issueStr);
    return;
  }

  StaticJsonDocument<256> doc;
  doc["station_id"] = stations[stIdx].id;
  doc["status"] = statusStr;
  doc["issue_type"] = issueStr;
  doc["timestamp"] = (unsigned long)(millis() / 1000);
  if (stations[stIdx].technician.length() > 0) {
    doc["technician"] = stations[stIdx].technician.c_str();
  }

  char buffer[256];
  serializeJson(doc, buffer);
  mqttClient.publish(stations[stIdx].topicStatus, buffer, false);

  Serial.printf("[TX][%s] %s\n", stations[stIdx].id, buffer);
}

void getStateStrings(AndonState st, const char *&statusStr, const char *&issueStr) {
  switch (st) {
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
}

// =============================================================================
//  CHUYỂN ĐỔI TIẾNG VIỆT UTF-8 SANG ASCII KHÔNG DẤU CHO LCD 1602
// =============================================================================
String formatTechForLcd(const String &raw) {
  String s = raw;
  int idx = s.indexOf('(');
  if (idx > 0) s = s.substring(0, idx);
  idx = s.indexOf('-');
  if (idx > 0) s = s.substring(0, idx);
  s.trim();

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
//  CẬP NHẬT ĐẦU RA (LED, LCD, BUZZER) THEO TRẠM ĐANG CHỌN (activeIdx)
// =============================================================================
void updateOutputs() {
  digitalWrite(LED_RED, LOW);
  digitalWrite(LED_YELLOW, LOW);
  digitalWrite(LED_GREEN, LOW);
  noTone(BUZZER);

  StationContext &st = stations[activeIdx];
  char line0[17];

  switch (st.state) {
  case NORMAL:
    digitalWrite(LED_GREEN, HIGH);
    lcd.clear();
    lcd.setCursor(0, 0);
    snprintf(line0, sizeof(line0), "%s: RUNNING   ", st.id);
    lcd.print(line0);
    lcd.setCursor(0, 1);
    lcd.print(st.lineDesc);
    break;

  case WARNING:
    lcd.clear();
    lcd.setCursor(0, 0);
    snprintf(line0, sizeof(line0), "%s: CANH BAO! ", st.id);
    lcd.print(line0);
    lcd.setCursor(0, 1);
    lcd.print("LOW MATERIAL    ");
    break;

  case EMERGENCY:
    lcd.clear();
    lcd.setCursor(0, 0);
    snprintf(line0, sizeof(line0), "%s: KHAN CAP! ", st.id);
    lcd.print(line0);
    lcd.setCursor(0, 1);
    lcd.print("MACHINE FAILURE!");
    break;

  case ACKNOWLEDGED:
    digitalWrite(LED_YELLOW, HIGH);
    lcd.clear();
    lcd.setCursor(0, 0);
    snprintf(line0, sizeof(line0), "%s: TIEP NHAN ", st.id);
    lcd.print(line0);
    lcd.setCursor(0, 1);
    if (st.technician.length() > 0) {
      String asciiTech = formatTechForLcd(st.technician);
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
//  XỬ LÝ CHUYỂN TRẠNG THÁI CHO TRẠM BẤT KỲ (stIdx)
// =============================================================================
void changeStationState(int stIdx, AndonState newState, const char *statusStr, const char *issueStr) {
  if (stIdx < 0 || stIdx >= NUM_STATIONS)
    return;
  if (newState == stations[stIdx].state)
    return;

  AndonState prevState = stations[stIdx].state;
  stations[stIdx].state = newState;

  // Lưu trạng thái của từng trạm vào NVS Flash để khôi phục khi mất điện
  preferences.putInt(stations[stIdx].nvsKey, (int)newState);

  Serial.printf("[FSM][%s] %d -> %d\n", stations[stIdx].id, prevState, newState);

  // Nếu trạm vừa đổi trạng thái chính là trạm đang hiển thị trên Wokwi thì cập nhật LED/LCD ngay
  if (stIdx == activeIdx) {
    updateOutputs();
  }
  publishStationStatus(stIdx, statusStr, issueStr);
}

int findStationIndex(const char *stationId) {
  if (!stationId) return -1;
  for (int i = 0; i < NUM_STATIONS; i++) {
    if (strcmp(stations[i].id, stationId) == 0) {
      return i;
    }
  }
  return -1;
}

// =============================================================================
//  CALLBACK NHẬN LỆNH MQTT TỪ WEB DASHBOARD CHO MỌI TRẠM (ST01, ST02, ST03)
// =============================================================================
void onMqttMessage(char *topic, byte *payload, unsigned int length) {
  StaticJsonDocument<256> doc;
  DeserializationError err = deserializeJson(doc, payload, length);

  if (err) {
    Serial.printf("[RX] Loi parse JSON: %s\n", err.c_str());
    return;
  }

  const char *cmd = doc["command"].as<const char *>();
  const char *stationId = doc["station_id"].as<const char *>();
  const char *tech = doc["technician"].as<const char *>();
  const char *issueType = doc["issue_type"].as<const char *>();

  int stIdx = findStationIndex(stationId);
  if (!cmd || stIdx < 0) {
    Serial.println("[RX] Bo qua: station_id khong hop le hoac thieu truong");
    return;
  }

  Serial.printf("[RX] Lenh: %s cho tram: %s\n", cmd, stationId);

  // 1. Lệnh ACKNOWLEDGE: Tiếp nhận sự cố tại trạm tương ứng
  if (strcmp(cmd, "ACKNOWLEDGE") == 0) {
    if (stations[stIdx].state == WARNING || stations[stIdx].state == EMERGENCY) {
      if (tech && strlen(tech) > 0) {
        stations[stIdx].technician = String(tech);
      } else {
        stations[stIdx].technician = "KT. VIEN";
      }
      changeStationState(stIdx, ACKNOWLEDGED, "ACKNOWLEDGED", "IN_REPAIR");
      Serial.printf("[FSM][%s] -> ACKNOWLEDGED boi: %s\n", stationId, stations[stIdx].technician.c_str());
    }
  }
  // 2. Lệnh RESET: Khôi phục trạm về NORMAL
  else if (strcmp(cmd, "RESET") == 0) {
    stations[stIdx].technician = "";
    changeStationState(stIdx, NORMAL, "NORMAL", "NONE");
    Serial.printf("[FSM][%s] -> NORMAL: Tram da reset hoan tat\n", stationId);
  }
  // 3. Lệnh SIMULATE (Hỗ trợ kích hoạt giả lập lỗi từ xa cho bất kỳ trạm nào khi demo)
  else if (strcmp(cmd, "TRIGGER_WARNING") == 0) {
    if (stations[stIdx].state == NORMAL) {
      changeStationState(stIdx, WARNING, "WARNING", issueType ? issueType : "MATERIAL_LOW");
    }
  }
  else if (strcmp(cmd, "TRIGGER_EMERGENCY") == 0) {
    if (stations[stIdx].state != EMERGENCY) {
      changeStationState(stIdx, EMERGENCY, "EMERGENCY", issueType ? issueType : "MACHINE_FAIL");
    }
  }
}

// =============================================================================
//  KẾT NỐI WIFI & MQTT
// =============================================================================
void setupWiFi() {
  Serial.println("\n[WiFi] Dang ket noi...");
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);

  int attempts = 0;
  while (WiFi.status() != WL_CONNECTED && attempts < 50) {
    delay(200);
    Serial.print(".");
    attempts++;
  }

  if (WiFi.status() == WL_CONNECTED) {
    Serial.printf("\n[WiFi] Da ket noi! IP: %s\n", WiFi.localIP().toString().c_str());
  } else {
    Serial.println("\n[WiFi] Khong ket noi duoc, se thu lai...");
  }
}

bool reconnectMQTT() {
  String clientId = "ESP32-ANDON-MULTI-" + String(random(0xFFFF), HEX);
  Serial.printf("[MQTT] Dang ket noi voi ID: %s...\n", clientId.c_str());

  const char *lwtPayload = "{\"station_id\":\"ALL\",\"status\":\"OFFLINE\",\"issue_type\":\"HARDWARE_DISCONNECTED\",\"timestamp\":0}";

  if (mqttClient.connect(clientId.c_str(), TOPICS_STATUS[0], 1, false, lwtPayload)) {
    Serial.println("[MQTT] Da ket noi broker thanh cong (Multi-Station Mode)!");

    // Subscribe wildcard nhận lệnh cho cả ST01, ST02, ST03
    mqttClient.subscribe(TOPIC_COMMAND_WILDCARD, 0);
    Serial.printf("[MQTT] Subscribed Wildcard: %s\n", TOPIC_COMMAND_WILDCARD);

    flushOfflineIncidents();

    // Gửi ngay trạng thái hiện tại của cả 3 trạm khi vừa kết nối
    for (int i = 0; i < NUM_STATIONS; i++) {
      const char *statusStr = "NORMAL";
      const char *issueStr = "NONE";
      getStateStrings(stations[i].state, statusStr, issueStr);
      publishStationStatus(i, statusStr, issueStr);
    }
    return true;
  }

  Serial.printf("[MQTT] That bai, ma loi: %d\n", mqttClient.state());
  return false;
}

// =============================================================================
//  QUÉT 4 NÚT NHẤN VẬT LÝ TRÊN WOKWI (NON-BLOCKING DEBOUNCE)
// =============================================================================
void scanButtons() {
  unsigned long now = millis();
  if (now - lastButtonPress < DEBOUNCE_DELAY)
    return;

  // --- BTN_STA (GPIO 32 - Nút Xanh Dương): Chuyển trạm ST01 -> ST02 -> ST03 ---
  if (digitalRead(BTN_STA) == LOW) {
    lastButtonPress = now;
    activeIdx = (activeIdx + 1) % NUM_STATIONS;
    Serial.printf("\n[STATION SWITCH] >>> Dang chon dieu khien tram: %s (%s) <<<\n",
                  stations[activeIdx].id, stations[activeIdx].lineDesc);
    updateOutputs();
    return;
  }

  // --- BTN_FAIL (GPIO 14 - Nút Đỏ): Báo lỗi máy cho trạm đang chọn -> EMERGENCY ---
  if (digitalRead(BTN_FAIL) == LOW && stations[activeIdx].state != EMERGENCY) {
    lastButtonPress = now;
    changeStationState(activeIdx, EMERGENCY, "EMERGENCY", "MACHINE_FAIL");
    Serial.printf("[BTN][%s] MACHINE FAIL -> EMERGENCY\n", stations[activeIdx].id);
  }

  // --- BTN_MAT (GPIO 12 - Nút Cam): Thiếu nguyên liệu cho trạm đang chọn -> WARNING ---
  if (digitalRead(BTN_MAT) == LOW && stations[activeIdx].state == NORMAL) {
    lastButtonPress = now;
    changeStationState(activeIdx, WARNING, "WARNING", "MATERIAL_LOW");
    Serial.printf("[BTN][%s] LOW MATERIAL -> WARNING\n", stations[activeIdx].id);
  }

  // --- BTN_RES (GPIO 27 - Nút Xanh Lá): Reset cục bộ cho trạm đang chọn -> NORMAL ---
  if (digitalRead(BTN_RES) == LOW && stations[activeIdx].state != NORMAL) {
    lastButtonPress = now;
    stations[activeIdx].technician = "";
    changeStationState(activeIdx, NORMAL, "NORMAL", "NONE");
    Serial.printf("[BTN][%s] LOCAL RESET -> NORMAL\n", stations[activeIdx].id);
  }
}

// =============================================================================
//  HIỆU ỨNG NHẤP NHÁY LED & CÒI THEO TRẠM ĐANG CHỌN (NON-BLOCKING)
// =============================================================================
void handleBlinkEffects() {
  unsigned long now = millis();
  unsigned long blinkInterval;
  AndonState activeState = stations[activeIdx].state;

  if (activeState == EMERGENCY) {
    blinkInterval = BLINK_EMERGENCY; // 200ms
  } else if (activeState == WARNING) {
    blinkInterval = BLINK_WARNING;   // 700ms
  } else {
    return;
  }

  if (now - lastBlinkTime >= blinkInterval) {
    lastBlinkTime = now;
    blinkState = !blinkState;

    if (activeState == EMERGENCY) {
      digitalWrite(LED_RED, blinkState ? HIGH : LOW);
      if (blinkState) {
        tone(BUZZER, 1200);
      } else {
        noTone(BUZZER);
      }
    } else if (activeState == WARNING) {
      digitalWrite(LED_YELLOW, blinkState ? HIGH : LOW);
      if (blinkState) {
        tone(BUZZER, 600);
      } else {
        noTone(BUZZER);
      }
    }
  }
}

// =============================================================================
//  HEARTBEAT: Gửi trạng thái định kỳ của cả 3 trạm lên Broker
// =============================================================================
void handleHeartbeat() {
  unsigned long now = millis();

  if (mqttClient.connected() && (now - lastStatusPublish >= STATUS_INTERVAL)) {
    lastStatusPublish = now;

    for (int i = 0; i < NUM_STATIONS; i++) {
      const char *statusStr = "NORMAL";
      const char *issueStr = "NONE";
      getStateStrings(stations[i].state, statusStr, issueStr);
      publishStationStatus(i, statusStr, issueStr);
    }
  }
}

// =============================================================================
//  SETUP
// =============================================================================
void setup() {
  Serial.begin(115200);
  Serial.println("\n==================================================");
  Serial.println("  SMART ANDON SYSTEM v3.0 - MULTI-STATION EDITION");
  Serial.println("  Quan ly Da tram: ST01 | ST02 | ST03 (Line 1)");
  Serial.println("==================================================\n");

  pinMode(BTN_FAIL, INPUT_PULLUP);
  pinMode(BTN_MAT, INPUT_PULLUP);
  pinMode(BTN_RES, INPUT_PULLUP);
  pinMode(BTN_STA, INPUT_PULLUP);

  pinMode(LED_RED, OUTPUT);
  pinMode(LED_YELLOW, OUTPUT);
  pinMode(LED_GREEN, OUTPUT);
  pinMode(BUZZER, OUTPUT);

  lcd.init();
  lcd.backlight();
  lcd.setCursor(0, 0);
  lcd.print("SMART ANDON v3.0");
  lcd.setCursor(0, 1);
  lcd.print("Multi-Station...");

  setupWiFi();

  mqttClient.setServer(MQTT_BROKER, MQTT_PORT);
  mqttClient.setCallback(onMqttMessage);
  mqttClient.setBufferSize(512);
  mqttClient.setKeepAlive(90);
  mqttClient.setSocketTimeout(15);

  // Khôi phục trạng thái của cả 3 trạm từ NVS Flash sau mất điện
  preferences.begin("andon", false);
  for (int i = 0; i < NUM_STATIONS; i++) {
    int saved = preferences.getInt(stations[i].nvsKey, NORMAL);
    if (saved == EMERGENCY || saved == WARNING) {
      stations[i].state = (AndonState)saved;
      Serial.printf("[NVS] Khoi phuc su co tram %s sau mat dien: %d\n", stations[i].id, saved);
    } else {
      stations[i].state = NORMAL;
    }
  }
  updateOutputs();

  Serial.println("[SETUP] He thong Da tram (ST01, ST02, ST03) san sang!\n");
}

// =============================================================================
//  LOOP (NON-BLOCKING 100%)
// =============================================================================
void loop() {
  if (!mqttClient.connected()) {
    unsigned long now = millis();
    if (now - lastReconnectAttempt >= RECONNECT_INTERVAL) {
      lastReconnectAttempt = now;
      reconnectMQTT();
    }
  } else {
    mqttClient.loop();
  }

  scanButtons();
  handleBlinkEffects();
  handleHeartbeat();
}
