/**
 * =============================================================================
 *  SMART ANDON SYSTEM - Firmware ESP32 (Giai đoạn 2 - v3.2)
 *  Kiến trúc phân tán: Mỗi trạm 1 ESP32 độc lập, 1 mã nguồn chung nhiều env build
 *  Cấu hình động: LINE_ID, STATION_ID, Topic MQTT & Last Will trên topic presence
 * =============================================================================
 */

#include <Arduino.h>
#include <WiFi.h>
#include <PubSubClient.h>
#include <Wire.h>
#include <LiquidCrystal_I2C.h>
#include <ArduinoJson.h>
#include <Preferences.h>
#include <freertos/semphr.h>
#include <string.h>

// =============================================================================
//  THAM SỐ ĐỊNH DANH CHUYỀN & TRẠM (TRUYỀN ĐỘNG TỪ platformio.ini)
// =============================================================================
#ifndef LINE_NUM
#define LINE_NUM 1
#endif

#ifndef STATION_NUM
#define STATION_NUM 1
#endif

#define STRINGIFY_VALUE(value) #value
#define STRINGIFY(value) STRINGIFY_VALUE(value)
#define LINE_ID "line" STRINGIFY(LINE_NUM)
#define STATION_TOPIC "station" STRINGIFY(STATION_NUM)
#if STATION_NUM < 10
  #define STATION_ID "ST0" STRINGIFY(STATION_NUM)
#else
  #define STATION_ID "ST" STRINGIFY(STATION_NUM)
#endif

#if STATION_NUM == 1
  #define STATION_DESC LINE_ID " - Cap Phoi"
#elif STATION_NUM == 2
  #define STATION_DESC LINE_ID " - May CNC "
#elif STATION_NUM == 3
  #define STATION_DESC LINE_ID " - Dong Goi"
#else
  #define STATION_DESC LINE_ID " - " STATION_ID
#endif

// =============================================================================
//  CẤU HÌNH MẠNG & TOPIC MQTT TẠO ĐỘNG TỪ LINE_ID + STATION_ID
// =============================================================================
const char *WIFI_SSID = "Wokwi-GUEST";
const char *WIFI_PASSWORD = "";

const char *MQTT_BROKER = "broker.hivemq.com";
const int MQTT_PORT = 1883;

const char *TOPIC_STATUS   = "andon/factory/" LINE_ID "/" STATION_TOPIC "/status";
const char *TOPIC_COMMAND  = "andon/factory/" LINE_ID "/" STATION_TOPIC "/command";
const char *TOPIC_PRESENCE = "andon/factory/" LINE_ID "/" STATION_TOPIC "/presence";

// =============================================================================
//  ĐỊNH NGHĨA CHÂN GPIO (3 NÚT NHẤN - 3 LED - 1 BUZZER - LCD I2C)
// =============================================================================
const int BTN_FAIL = 14; // Nút Đỏ   : Báo lỗi máy (Machine Fail)
const int BTN_MAT  = 12; // Nút Cam  : Báo thiếu nguyên liệu (Low Material)
const int BTN_RES  = 27; // Nút Xanh : Reset cục bộ (Local Reset)

const int LED_RED    = 26;
const int LED_YELLOW = 25;
const int LED_GREEN  = 33;

const int BUZZER = 13;

// =============================================================================
//  KHAI BÁO ĐỐI TƯỢNG & BỘ ĐỆM NGOẠI TUYẾN
// =============================================================================
LiquidCrystal_I2C lcd(0x27, 16, 2);
WiFiClient espClient;
PubSubClient mqttClient(espClient);
Preferences preferences;

String currentTechnician = "";

struct StatusMessage {
  char payload[256];
};
struct CommandMessage {
  byte payload[256];
  unsigned int length;
};
QueueHandle_t statusQueue;
QueueHandle_t commandQueue;
SemaphoreHandle_t controlReady;
SemaphoreHandle_t statusReady;

// =============================================================================
//  MÁY TRẠNG THÁI (FSM) & BIẾN THỜI GIAN NON-BLOCKING
// =============================================================================
enum AndonState {
  NORMAL,
  WARNING,
  EMERGENCY,
  ACKNOWLEDGED
};

AndonState currentState = NORMAL;
AndonState previousState = NORMAL;

unsigned long lastReconnectAttempt = 0;
const unsigned long RECONNECT_INTERVAL = 5000;

unsigned long lastBlinkTime = 0;
bool blinkState = false;

unsigned long lastStatusPublish = 0;
const unsigned long STATUS_INTERVAL = 5000;

const unsigned long BLINK_WARNING = 700;
const unsigned long BLINK_EMERGENCY = 200;

enum ButtonEvent : uint32_t { FAIL_PRESSED = 1, MATERIAL_PRESSED = 2, RESET_PRESSED = 4 };
QueueHandle_t buttonQueue;
unsigned long lastButtonPress[3];
void IRAM_ATTR onButtonInterrupt(void *arg) {
  BaseType_t wake = pdFALSE;
  const uint32_t event = reinterpret_cast<uintptr_t>(arg);
  if (xQueueSendFromISR(buttonQueue, &event, &wake) == pdPASS) {
    xSemaphoreGiveFromISR(controlReady, &wake);
  }
  if (wake) portYIELD_FROM_ISR();
}
const unsigned long DEBOUNCE_DELAY = 200;

// =============================================================================
//  HÀM GỬI TRẠNG THÁI & PRESENCE QUA MQTT
// =============================================================================
void publishStatus(const char *statusStr, const char *issueStr) {
  StaticJsonDocument<256> doc;
  doc["line_id"] = LINE_ID;
  doc["station_id"] = STATION_ID;
  doc["status"] = statusStr;
  doc["issue_type"] = issueStr;
  doc["timestamp"] = (unsigned long)(millis() / 1000);
  if (currentTechnician.length() > 0) {
    doc["technician"] = currentTechnician.c_str();
  }

  StatusMessage message{};
  serializeJson(doc, message.payload);
  if (xQueueSend(statusQueue, &message, 0) != pdPASS) {
    Serial.println("[MQTT] Bo dem trang thai day");
  } else {
    xSemaphoreGive(statusReady);
  }
}

void publishPresenceOnline() {
  if (!mqttClient.connected()) return;
  const char *onlinePayload =
      "{\"line_id\":\"" LINE_ID "\",\"station_id\":\"" STATION_ID
      "\",\"online\":true,\"status\":\"ONLINE\"}";
  mqttClient.publish(TOPIC_PRESENCE, onlinePayload, true);
  Serial.printf("[PRESENCE][%s/%s] Published ONLINE -> %s\n", LINE_ID, STATION_ID, TOPIC_PRESENCE);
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
//  CẬP NHẬT ĐẦU RA (LED, LCD) HIỂN THỊ RÕ MÃ TRẠM + MÃ CHUYỀN
// =============================================================================
void updateOutputs() {
  digitalWrite(LED_RED, LOW);
  digitalWrite(LED_YELLOW, LOW);
  digitalWrite(LED_GREEN, LOW);
  noTone(BUZZER);

  char line0[17];

  switch (currentState) {
  case NORMAL:
    digitalWrite(LED_GREEN, HIGH);
    lcd.clear();
    lcd.setCursor(0, 0);
    snprintf(line0, sizeof(line0), "%s: RUNNING   ", STATION_ID);
    lcd.print(line0);
    lcd.setCursor(0, 1);
    lcd.print(STATION_DESC);
    break;

  case WARNING:
    lcd.clear();
    lcd.setCursor(0, 0);
    snprintf(line0, sizeof(line0), "%s: CANH BAO! ", STATION_ID);
    lcd.print(line0);
    lcd.setCursor(0, 1);
    lcd.print("LOW MATERIAL    ");
    break;

  case EMERGENCY:
    lcd.clear();
    lcd.setCursor(0, 0);
    snprintf(line0, sizeof(line0), "%s: KHAN CAP! ", STATION_ID);
    lcd.print(line0);
    lcd.setCursor(0, 1);
    lcd.print("MACHINE FAILURE!");
    break;

  case ACKNOWLEDGED:
    digitalWrite(LED_YELLOW, HIGH);
    lcd.clear();
    lcd.setCursor(0, 0);
    snprintf(line0, sizeof(line0), "%s: TIEP NHAN ", STATION_ID);
    lcd.print(line0);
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

void changeState(AndonState newState, const char *statusStr, const char *issueStr) {
  if (newState == currentState)
    return;

  previousState = currentState;
  currentState = newState;

  preferences.putInt("fsm_state", (int)currentState);
  // Once saved, let the network task send while the LCD updates.
  publishStatus(statusStr, issueStr);
  updateOutputs();
  Serial.printf("[FSM][%s/%s] %d -> %d\n", LINE_ID, STATION_ID, previousState, currentState);
}

// =============================================================================
//  CALLBACK NHẬN LỆNH MQTT RIÊNG CHO TRẠM NÀY
// =============================================================================
void onMqttMessage(char *, byte *payload, unsigned int length) {
  CommandMessage message{};
  if (length > sizeof(message.payload)) return;
  memcpy(message.payload, payload, length);
  message.length = length;
  if (xQueueSend(commandQueue, &message, 0) != pdPASS) {
    Serial.println("[MQTT] Bo dem lenh day");
  } else {
    xSemaphoreGive(controlReady);
  }
}

void handleCommand(const CommandMessage &message) {
  StaticJsonDocument<256> doc;
  DeserializationError err = deserializeJson(doc, message.payload, message.length);
  if (err) return;

  const char *cmd = doc["command"].as<const char *>();
  const char *stationId = doc["station_id"].as<const char *>();
  const char *tech = doc["technician"].as<const char *>();
  const char *issueType = doc["issue_type"].as<const char *>();

  if (!cmd || !stationId || strcmp(stationId, STATION_ID) != 0) {
    return;
  }

  Serial.printf("[RX][%s/%s] Nhan lenh: %s\n", LINE_ID, STATION_ID, cmd);

  if (strcmp(cmd, "ACKNOWLEDGE") == 0) {
    if (currentState == WARNING || currentState == EMERGENCY) {
      currentTechnician = (tech && strlen(tech) > 0) ? String(tech) : "KT. VIEN";
      changeState(ACKNOWLEDGED, "ACKNOWLEDGED", "IN_REPAIR");
    }
  } else if (strcmp(cmd, "RESET") == 0) {
    currentTechnician = "";
    changeState(NORMAL, "NORMAL", "NONE");
  } else if (strcmp(cmd, "TRIGGER_WARNING") == 0) {
    if (currentState == NORMAL) {
      changeState(WARNING, "WARNING", issueType ? issueType : "MATERIAL_LOW");
    }
  } else if (strcmp(cmd, "TRIGGER_EMERGENCY") == 0) {
    if (currentState != EMERGENCY) {
      changeState(EMERGENCY, "EMERGENCY", issueType ? issueType : "MACHINE_FAIL");
    }
  }
}

// =============================================================================
//  WIFI & MQTT (CLIENT ID RIÊNG + LAST WILL TRÊN TOPIC PRESENCE)
// =============================================================================
void setupWiFi() {
  Serial.printf("\n[WiFi][%s/%s] Dang ket noi...\n", LINE_ID, STATION_ID);
  WiFi.mode(WIFI_STA);
  WiFi.setSleep(false);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
}

bool reconnectMQTT() {
  String clientId = String("ESP32-ANDON-") + LINE_ID + "-" + STATION_ID + "-" + String(random(0xFFFF), HEX);
  Serial.printf("[MQTT][%s/%s] Ket noi voi clientId: %s...\n", LINE_ID, STATION_ID, clientId.c_str());

  // Cấu hình Last Will (LWT) trên topic presence (QoS 1, retain = true)
  const char *lwtPayload =
      "{\"line_id\":\"" LINE_ID "\",\"station_id\":\"" STATION_ID
      "\",\"online\":false,\"status\":\"OFFLINE\"}";

  if (mqttClient.connect(clientId.c_str(), TOPIC_PRESENCE, 1, true, lwtPayload)) {
    espClient.setNoDelay(true);
    Serial.printf("[MQTT][%s/%s] Ket noi thanh cong (LWT tren %s)!\n", LINE_ID, STATION_ID, TOPIC_PRESENCE);

    mqttClient.subscribe(TOPIC_COMMAND, 0);
    publishPresenceOnline();
    return true;
  }

  Serial.printf("[MQTT][%s/%s] That bai, ma loi: %d\n", LINE_ID, STATION_ID, mqttClient.state());
  return false;
}

void handleButtons() {
  uint32_t events = 0;
  uint32_t event;
  for (unsigned int i = 0; i < 16 && xQueueReceive(buttonQueue, &event, 0) == pdPASS; ++i) {
    events |= event;
  }
  const unsigned long now = millis();
  uint32_t accepted = 0;
  for (unsigned int i = 0; i < 3; ++i) {
    const uint32_t bit = 1U << i;
    if ((events & bit) && now - lastButtonPress[i] >= DEBOUNCE_DELAY) {
      lastButtonPress[i] = now;
      accepted |= bit;
    }
  }
  if (accepted & FAIL_PRESSED) {
    changeState(EMERGENCY, "EMERGENCY", "MACHINE_FAIL");
  } else if ((accepted & MATERIAL_PRESSED) && currentState == NORMAL) {
    changeState(WARNING, "WARNING", "MATERIAL_LOW");
  } else if ((accepted & RESET_PRESSED) && currentState != NORMAL) {
    currentTechnician = "";
    changeState(NORMAL, "NORMAL", "NONE");
  }
}

void runNetwork(void *) {
  setupWiFi();
  lastReconnectAttempt = millis() - RECONNECT_INTERVAL;
  bool wasOnline = false;
  for (;;) {
    const unsigned long now = millis();
    if (WiFi.status() != WL_CONNECTED) {
      if (wasOnline) espClient.stop();
      wasOnline = false;
      if (now - lastReconnectAttempt >= RECONNECT_INTERVAL) {
        lastReconnectAttempt = now;
        WiFi.reconnect();
      }
    } else {
      if (!mqttClient.connected() &&
          (!wasOnline || now - lastReconnectAttempt >= RECONNECT_INTERVAL)) {
        lastReconnectAttempt = now;
        reconnectMQTT();
      }
      wasOnline = true;
      if (mqttClient.loop()) {
        StatusMessage message;
        if (xQueuePeek(statusQueue, &message, 0) == pdPASS &&
            mqttClient.publish(TOPIC_STATUS, message.payload, false)) {
          xQueueReceive(statusQueue, &message, 0);
          if (uxQueueMessagesWaiting(statusQueue) > 0) continue;
        }
      }
    }
    // Outbound events wake this task immediately. The timeout services MQTT receive.
    xSemaphoreTake(statusReady, pdMS_TO_TICKS(10));
  }
}

void handleBlinkEffects() {
  unsigned long now = millis();
  unsigned long blinkInterval;

  if (currentState == EMERGENCY) {
    blinkInterval = BLINK_EMERGENCY;
  } else if (currentState == WARNING) {
    blinkInterval = BLINK_WARNING;
  } else {
    return;
  }

  if (now - lastBlinkTime >= blinkInterval) {
    lastBlinkTime = now;
    blinkState = !blinkState;

    if (currentState == EMERGENCY) {
      digitalWrite(LED_RED, blinkState ? HIGH : LOW);
      if (blinkState) tone(BUZZER, 1200);
      else noTone(BUZZER);
    } else if (currentState == WARNING) {
      digitalWrite(LED_YELLOW, blinkState ? HIGH : LOW);
      if (blinkState) tone(BUZZER, 600);
      else noTone(BUZZER);
    }
  }
}

void handleHeartbeat() {
  unsigned long now = millis();
  if (uxQueueMessagesWaiting(statusQueue) == 0 && now - lastStatusPublish >= STATUS_INTERVAL) {
    lastStatusPublish = now;
    const char *statusStr = "NORMAL";
    const char *issueStr = "NONE";
    getStateStrings(currentState, statusStr, issueStr);
    publishStatus(statusStr, issueStr);
  }
}

void setup() {
  Serial.begin(115200);
  randomSeed(micros());

  Serial.println("\n==================================================");
  Serial.printf("  SMART ANDON v3.2 - %s / %s\n", LINE_ID, STATION_ID);
  Serial.printf("  Status  : %s\n", TOPIC_STATUS);
  Serial.printf("  Command : %s\n", TOPIC_COMMAND);
  Serial.printf("  Presence: %s\n", TOPIC_PRESENCE);
  Serial.println("==================================================\n");

  pinMode(BTN_FAIL, INPUT_PULLUP);
  pinMode(BTN_MAT, INPUT_PULLUP);
  pinMode(BTN_RES, INPUT_PULLUP);

  pinMode(LED_RED, OUTPUT);
  pinMode(LED_YELLOW, OUTPUT);
  pinMode(LED_GREEN, OUTPUT);
  pinMode(BUZZER, OUTPUT);

  lcd.init();
  lcd.backlight();
  lcd.setCursor(0, 0);
  lcd.print("ANDON " STATION_ID " " LINE_ID);
  lcd.setCursor(0, 1);
  lcd.print("Khoi dong...    ");

  statusQueue = xQueueCreate(32, sizeof(StatusMessage));
  commandQueue = xQueueCreate(8, sizeof(CommandMessage));
  controlReady = xSemaphoreCreateBinary();
  statusReady = xSemaphoreCreateBinary();
  configASSERT(statusQueue && commandQueue && controlReady && statusReady);

  mqttClient.setServer(MQTT_BROKER, MQTT_PORT);
  mqttClient.setCallback(onMqttMessage);
  mqttClient.setBufferSize(512);
  mqttClient.setKeepAlive(90);
  mqttClient.setSocketTimeout(15);

  preferences.begin("andon", false);
  int savedState = preferences.getInt("fsm_state", NORMAL);
  if (savedState == EMERGENCY || savedState == WARNING) {
    currentState = (AndonState)savedState;
  } else {
    currentState = NORMAL;
  }
  updateOutputs();
  buttonQueue = xQueueCreate(16, sizeof(uint32_t));
  configASSERT(buttonQueue);
  for (auto &lastPress : lastButtonPress) lastPress = millis() - DEBOUNCE_DELAY;
  attachInterruptArg(BTN_FAIL, onButtonInterrupt, reinterpret_cast<void *>(FAIL_PRESSED), FALLING);
  attachInterruptArg(BTN_MAT, onButtonInterrupt, reinterpret_cast<void *>(MATERIAL_PRESSED), FALLING);
  attachInterruptArg(BTN_RES, onButtonInterrupt, reinterpret_cast<void *>(RESET_PRESSED), FALLING);
  const BaseType_t networkStarted = xTaskCreate(runNetwork, "andon-network", 6144, nullptr, 1, nullptr);
  if (networkStarted != pdPASS) Serial.println("[MQTT] Khong khoi dong duoc tac vu mang");
  lastStatusPublish = millis() - STATUS_INTERVAL;
}

void loop() {
  handleButtons();
  CommandMessage message;
  if (xQueueReceive(commandQueue, &message, 0) == pdPASS) handleCommand(message);
  handleBlinkEffects();
  handleHeartbeat();
  if (uxQueueMessagesWaiting(buttonQueue) == 0 && uxQueueMessagesWaiting(commandQueue) == 0) {
    xSemaphoreTake(controlReady, pdMS_TO_TICKS(20));
  }
}
