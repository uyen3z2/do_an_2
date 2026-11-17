#include <WiFi.h>
#include <WebServer.h>
#include <Wire.h>
#include <Adafruit_GFX.h>
#include <Adafruit_SSD1306.h>
#include <DHT.h>
#include <WiFiClientSecure.h>
#include <UniversalTelegramBot.h>
#include "freertos/FreeRTOS.h"
#include "freertos/queue.h"
#include <LittleFS.h>
#include "freertos/semphr.h"
#include "esp_heap_caps.h"
#include <time.h>
#include "secrets.h"


#define DTG_DEBUG 1
#include <dtg.h>

DtgWiFi dtg(
      PROJECT_ID,
     GW_ALIAS,
     MQTT_USER,
     MQTT_PASS,
     CLIENT_ID
);


// Khai báo WiFi
const char* ssid = WIFI_SSID;
const char* password = WIFI_PASS;

const long GMT_OFFSET_SEC = 7 * 3600; // Mui gio Viet Nam (UTC+7)
const int DAYLIGHT_OFFSET_SEC = 0;
const char* NTP_SERVER_1 = "pool.ntp.org";
const char* NTP_SERVER_2 = "time.nist.gov";
const char* NTP_SERVER_3 = "time.google.com";
const time_t MIN_VALID_EPOCH = 1700000000; // Moc xac nhan thoi gian NTP hop le

// ========== 2. CAM BIEN & THIET BI ==========
#define DHTPIN 4
#define DHTTYPE DHT11
#define LDR_PIN 27
#define LED_PIN 2 // Chan dieu khien (LED onboard GPIO 2 mo phong Relay)

DHT dht(DHTPIN, DHTTYPE);

// ========== 3. OLED ==========
#define SCREEN_WIDTH 128
#define SCREEN_HEIGHT 64
#define OLED_RESET -1

Adafruit_SSD1306 display(
  SCREEN_WIDTH,
  SCREEN_HEIGHT,
  &Wire,
  OLED_RESET
);

// ========== 4. WEB SERVER & TELEGRAM ==========
WebServer server(80);
WiFiClientSecure secured_client;
UniversalTelegramBot bot(BOT_TOKEN, secured_client);

// ========== 5. LUU TRU LICH SU (LITTLEFS RING BUFFER) ==========
#define HISTORY_FILE "/history.csv"
#define HISTORY_TMP_FILE "/history.tmp"
const size_t MAX_HISTORY_RECORDS = 30;          // Luu toi da 30 mau de tiet kiem RAM
const unsigned long HISTORY_INTERVAL = 60000UL; // Chu ky ghi lich su vao Flash: 60 giay

struct HistoryRecord {
  uint32_t timestamp;
  float temperature;
  float humidity;
  uint8_t light;
};

HistoryRecord historyBuffer[MAX_HISTORY_RECORDS];
size_t historyCount = 0;
bool littleFsReady = false;
unsigned long lastHistorySaveTime = 0;
bool initialHistorySaved = false;

// ========== FREERTOS ==========
QueueHandle_t telegramQueue = NULL;
SemaphoreHandle_t sensorMutex = NULL;
SemaphoreHandle_t historyMutex = NULL;
TaskHandle_t sensorTaskHandle = NULL;
TaskHandle_t telegramTaskHandle = NULL;

struct TelegramMessage {
  char text[256];
};

bool enqueueTelegramMessage(const char *message) {
  if (telegramQueue == NULL || message == NULL) {
    return false;
  }

  TelegramMessage telegramMessage;
  snprintf(telegramMessage.text, sizeof(telegramMessage.text), "%s", message);

  if (xQueueSend(telegramQueue, &telegramMessage, 0) == pdPASS) {
    return true;
  }

  Serial.println("Telegram Queue day, khong the them tin nhan!");
  return false;
}

// Nguong canh bao & dieu khien tu dong
const float TEMP_THRESHOLD = 30.0;
const float HUMIDITY_THRESHOLD = 80.0;

// Trang thai canh bao, ket noi & che do hoat dong
bool tempAlertSent = false;
bool humidityAlertSent = false;
bool ipPrinted = false;
bool ntpConfigured = false;
bool ntpSyncedPrinted = false;

bool isAutoMode = true;   // true = Che do TU DONG (Auto), false = Che do THU CONG (Manual)
bool relayState = false;  // Trang thai thiet bi (GPIO 2)

float temperature = NAN;
float humidity = NAN;
int lightState = HIGH;
int lastLightState = -1;

unsigned long lastReadTime = 0;
const unsigned long READ_INTERVAL = 3000;     // Chu ky doc cam bien: 3 giay de DHT11 on dinh
unsigned long lastMemoryPrintTime = 0;
unsigned long lastBotCheckTime = 0;
const unsigned long BOT_CHECK_INTERVAL = 4000; // Kiem tra lenh Telegram moi 4 giay de tranh nghen SSL

// ========== HAM TIEN ICH THOI GIAN NTP ==========
bool isTimeSynced() {
  return time(nullptr) >= MIN_VALID_EPOCH;
}

void formatDateTime(time_t rawTime, char *buffer, size_t bufferSize) {
  if (rawTime < MIN_VALID_EPOCH) {
    snprintf(buffer, bufferSize, "Chua dong bo NTP");
    return;
  }
  struct tm timeInfo;
  localtime_r(&rawTime, &timeInfo);
  strftime(buffer, bufferSize, "%d/%m/%Y %H:%M:%S", &timeInfo);
}

void formatShortTime(time_t rawTime, char *buffer, size_t bufferSize) {
  if (rawTime < MIN_VALID_EPOCH) {
    snprintf(buffer, bufferSize, "--:--");
    return;
  }
  struct tm timeInfo;
  localtime_r(&rawTime, &timeInfo);
  strftime(buffer, bufferSize, "%H:%M", &timeInfo);
}

// Cap nhat phan cung Relay/LED
void applyRelayOutput(bool state) {
  relayState = state;
  digitalWrite(LED_PIN, relayState ? HIGH : LOW);
}

// ========== QUAN LY DU LIEU LICH SU TREN LITTLEFS ==========
void loadHistoryFromFS() {
  if (!littleFsReady) return;

  if (!LittleFS.exists(HISTORY_FILE)) {
    Serial.println("[History] Chua co file lich su cu, se tao moi khi co du lieu NTP.");
    return;
  }

  File file = LittleFS.open(HISTORY_FILE, "r");
  if (!file) {
    Serial.println("[History] Loi: Khong the mo file lich su de doc!");
    return;
  }

  historyCount = 0;
  while (file.available()) {
    String line = file.readStringUntil('\n');
    line.trim();
    if (line.length() == 0) continue;

    unsigned long ts = 0;
    float t = NAN;
    float h = NAN;
    int l = 0;

    if (sscanf(line.c_str(), "%lu,%f,%f,%d", &ts, &t, &h, &l) == 4) {
      if ((time_t)ts >= MIN_VALID_EPOCH && isfinite(t) && isfinite(h)) {
        if (historyCount < MAX_HISTORY_RECORDS) {
          historyBuffer[historyCount++] = {(uint32_t)ts, t, h, (uint8_t)(l ? 1 : 0)};
        } else {
          memmove(&historyBuffer[0], &historyBuffer[1], (MAX_HISTORY_RECORDS - 1) * sizeof(HistoryRecord));
          historyBuffer[MAX_HISTORY_RECORDS - 1] = {(uint32_t)ts, t, h, (uint8_t)(l ? 1 : 0)};
        }
      }
    }
  }
  file.close();

  Serial.printf("[History] Da khoi phuc %u mau lich su tu LittleFS.\n", (unsigned int)historyCount);
}

bool saveHistoryToFS() {
  if (!littleFsReady) return false;

  File file = LittleFS.open(HISTORY_TMP_FILE, "w");
  if (!file) {
    Serial.println("[History] Loi: Khong tao duoc file tam!");
    return false;
  }

  for (size_t i = 0; i < historyCount; i++) {
    file.printf(
      "%lu,%.1f,%.1f,%u\n",
      (unsigned long)historyBuffer[i].timestamp,
      historyBuffer[i].temperature,
      historyBuffer[i].humidity,
      (unsigned int)historyBuffer[i].light
    );
  }
  file.close();

  if (LittleFS.exists(HISTORY_FILE)) {
    LittleFS.remove(HISTORY_FILE);
  }
  if (!LittleFS.rename(HISTORY_TMP_FILE, HISTORY_FILE)) {
    Serial.println("[History] Loi: Khong doi ten duoc file lich su!");
    return false;
  }

  return true;
}

void appendHistoryRecord(uint32_t ts, float t, float h, int l) {
  if (historyMutex == NULL) return;
  if (xSemaphoreTake(historyMutex, pdMS_TO_TICKS(250)) != pdTRUE) {
    Serial.println("[History] Bo qua ghi lich su do mutex ban!");
    return;
  }

  HistoryRecord rec = {ts, t, h, (uint8_t)(l ? 1 : 0)};

  if (historyCount < MAX_HISTORY_RECORDS) {
    historyBuffer[historyCount++] = rec;
  } else {
    memmove(&historyBuffer[0], &historyBuffer[1], (MAX_HISTORY_RECORDS - 1) * sizeof(HistoryRecord));
    historyBuffer[MAX_HISTORY_RECORDS - 1] = rec;
  }

  bool ok = saveHistoryToFS();
  size_t totalSaved = historyCount;
  xSemaphoreGive(historyMutex);

  if (ok) {
    char timeBuf[32];
    formatDateTime((time_t)ts, timeBuf, sizeof(timeBuf));
    Serial.printf("[History] Da luu mau #%u (%s | %.1f C | %.1f %% | LDR:%d)\n",
                  (unsigned int)totalSaved, timeBuf, t, h, l);
  }
}

// ========== 6. GIAO DIEN WEB & API ==========
void handleRoot() {
  File file = LittleFS.open("/index.html", "r");

  if (!file) {
    server.send(
      500,
      "text/plain; charset=utf-8",
      "Khong the mo file index.html! Hay upload LittleFS filesystem image."
    );
    Serial.println("Loi: Khong mo duoc index.html!");
    return;
  }

  server.streamFile(file, "text/html; charset=utf-8");
  file.close();
}

void handleData() {
  float currentTemperature;
  float currentHumidity;
  int currentLight;

  if (xSemaphoreTake(sensorMutex, pdMS_TO_TICKS(50)) != pdTRUE) {
    server.send(503, "application/json", "{\"error\":\"Sensor data busy\"}");
    return;
  }

  currentTemperature = temperature;
  currentHumidity = humidity;
  currentLight = lightState;
  xSemaphoreGive(sensorMutex);

  size_t savedCount = 0;
  if (historyMutex != NULL && xSemaphoreTake(historyMutex, pdMS_TO_TICKS(30)) == pdTRUE) {
    savedCount = historyCount;
    xSemaphoreGive(historyMutex);
  }

  time_t now = time(nullptr);
  bool synced = now >= MIN_VALID_EPOCH;
  char timeStr[32];
  formatDateTime(now, timeStr, sizeof(timeStr));

  char json[360];
  char tempBuffer[20];
  char humBuffer[20];

  if (isfinite(currentTemperature)) {
    snprintf(tempBuffer, sizeof(tempBuffer), "%.1f", currentTemperature);
  } else {
    snprintf(tempBuffer, sizeof(tempBuffer), "null");
  }

  if (isfinite(currentHumidity)) {
    snprintf(humBuffer, sizeof(humBuffer), "%.1f", currentHumidity);
  } else {
    snprintf(humBuffer, sizeof(humBuffer), "null");
  }

  int length = snprintf(
    json,
    sizeof(json),
    "{\"temperature\":%s,\"humidity\":%s,\"light\":%d,\"autoMode\":%s,\"relay\":%s,"
    "\"timestamp\":%lu,\"timeStr\":\"%s\",\"ntpSynced\":%s,"
    "\"historyCount\":%u,\"maxHistory\":%u,\"historyIntervalSec\":%lu}",
    tempBuffer,
    humBuffer,
    currentLight,
    isAutoMode ? "true" : "false",
    relayState ? "true" : "false",
    synced ? (unsigned long)now : 0UL,
    timeStr,
    synced ? "true" : "false",
    (unsigned int)savedCount,
    (unsigned int)MAX_HISTORY_RECORDS,
    HISTORY_INTERVAL / 1000UL
  );

  if (length < 0 || (size_t)length >= sizeof(json)) {
    server.send(500, "application/json", "{\"error\":\"JSON generation failed\"}");
    return;
  }

  server.sendHeader("Cache-Control", "no-store");
  server.send(200, "application/json; charset=utf-8", json);
}

// Chuyen doi che do Auto / Manual tu Web
void handleModeToggle() {
  isAutoMode = !isAutoMode;
  Serial.printf("[WEB] Chuyen che do hoat dong -> %s\n", isAutoMode ? "TU DONG (AUTO)" : "THU CONG (MANUAL)");

  String msg = "CHUYEN CHE DO (WEB)\nChe do hien tai: " + String(isAutoMode ? "TU DONG (AUTO)" : "THU CONG (MANUAL)");
  enqueueTelegramMessage(msg.c_str());

  char resp[96];
  snprintf(resp, sizeof(resp), "{\"ok\":true,\"autoMode\":%s,\"relay\":%s}",
           isAutoMode ? "true" : "false",
           relayState ? "true" : "false");
  server.sendHeader("Cache-Control", "no-store");
  server.send(200, "application/json; charset=utf-8", resp);
}

// Dieu khien bat/tat thiet bi thu cong tu Web (chi cho phep khi o che do Manual)
void handleToggle() {
  if (isAutoMode) {
    server.sendHeader("Cache-Control", "no-store");
    server.send(409, "application/json; charset=utf-8",
                "{\"ok\":false,\"error\":\"Dang o che do TU DONG (Auto). Hay chuyen sang THU CONG (Manual) truoc!\"}");
    return;
  }

  applyRelayOutput(!relayState);
  Serial.printf("[WEB] Dieu khien thu cong -> Trang thai thiet bi: %s\n", relayState ? "BAT" : "TAT");

  String msg = "DIEU KHIEN THU CONG (WEB)\nTrang thai thiet bi: " + String(relayState ? "DANG BAT" : "DA TAT");
  enqueueTelegramMessage(msg.c_str());

  char resp[96];
  snprintf(resp, sizeof(resp), "{\"ok\":true,\"autoMode\":false,\"relay\":%s}", relayState ? "true" : "false");
  server.sendHeader("Cache-Control", "no-store");
  server.send(200, "application/json; charset=utf-8", resp);
}

void handleHistory() {
  if (historyMutex == NULL || xSemaphoreTake(historyMutex, pdMS_TO_TICKS(150)) != pdTRUE) {
    server.send(503, "application/json", "{\"error\":\"History busy\"}");
    return;
  }

  server.setContentLength(CONTENT_LENGTH_UNKNOWN);
  server.sendHeader("Cache-Control", "no-store");
  server.send(200, "application/json; charset=utf-8", "");

  char headerBuf[128];
  snprintf(
    headerBuf,
    sizeof(headerBuf),
    "{\"intervalSec\":%lu,\"maxRecords\":%u,\"count\":%u,\"records\":[",
    HISTORY_INTERVAL / 1000UL,
    (unsigned int)MAX_HISTORY_RECORDS,
    (unsigned int)historyCount
  );
  server.sendContent(headerBuf);

  char chunkBuf[512];
  size_t offset = 0;

  for (size_t i = 0; i < historyCount; i++) {
    char itemBuf[64];
    int itemLen = snprintf(
      itemBuf,
      sizeof(itemBuf),
      "%s{\"ts\":%lu,\"t\":%.1f,\"h\":%.1f,\"l\":%u}",
      (i > 0) ? "," : "",
      (unsigned long)historyBuffer[i].timestamp,
      historyBuffer[i].temperature,
      historyBuffer[i].humidity,
      (unsigned int)historyBuffer[i].light
    );

    if (itemLen > 0) {
      if (offset + (size_t)itemLen >= sizeof(chunkBuf)) {
        chunkBuf[offset] = '\0';
        server.sendContent(chunkBuf);
        offset = 0;
      }
      memcpy(chunkBuf + offset, itemBuf, (size_t)itemLen);
      offset += (size_t)itemLen;
    }
  }

  if (offset > 0) {
    chunkBuf[offset] = '\0';
    server.sendContent(chunkBuf);
  }

  server.sendContent("]}");
  server.sendContent("");

  xSemaphoreGive(historyMutex);
}

void handleClearHistory() {
  if (historyMutex == NULL || xSemaphoreTake(historyMutex, pdMS_TO_TICKS(200)) != pdTRUE) {
    server.send(503, "application/json", "{\"error\":\"History busy\"}");
    return;
  }

  historyCount = 0;
  initialHistorySaved = false;
  if (littleFsReady && LittleFS.exists(HISTORY_FILE)) {
    LittleFS.remove(HISTORY_FILE);
  }
  xSemaphoreGive(historyMutex);

  Serial.println("[History] Da xoa toan bo du lieu lich su!");
  server.sendHeader("Cache-Control", "no-store");
  server.send(200, "application/json; charset=utf-8", "{\"ok\":true}");
}

// ========== 7. CAP NHAT OLED ==========
void updateOLED() {
  float currentTemperature;
  float currentHumidity;
  int currentLight;

  if (xSemaphoreTake(sensorMutex, pdMS_TO_TICKS(50)) == pdTRUE) {
    currentTemperature = temperature;
    currentHumidity = humidity;
    currentLight = lightState;
    xSemaphoreGive(sensorMutex);
  } else {
    return;
  }

  display.clearDisplay();
  display.setTextColor(SSD1306_WHITE);

  // ================= 1. HEADER =================
  display.setTextSize(1);
  display.setCursor(0, 0);
  display.print(isAutoMode ? "ESP32 [AUTO]" : "ESP32 [MAN]");

  if (isTimeSynced()) {
    char clockBuf[8];
    formatShortTime(time(nullptr), clockBuf, sizeof(clockBuf));
    display.setCursor(78, 0);
    display.print(clockBuf);
  }

  if (WiFi.status() == WL_CONNECTED) {
    display.fillRect(112, 6, 2, 2, SSD1306_WHITE);
    display.fillRect(115, 4, 2, 4, SSD1306_WHITE);
    display.fillRect(118, 2, 2, 6, SSD1306_WHITE);
    display.fillRect(121, 0, 2, 8, SSD1306_WHITE);
  } else {
    display.setCursor(96, 0);
    display.print("NO WF");
  }

  display.drawLine(0, 10, 127, 10, SSD1306_WHITE);

  // ================= 2. GIUA: NHIET DO & DO AM =================
  display.drawLine(63, 11, 63, 42, SSD1306_WHITE);

  // --- NHIET DO ---
  display.setTextSize(1);
  display.setCursor(5, 14);
  display.print("NHIET DO");

  display.setCursor(2, 26);
  if (isnan(currentTemperature)) {
    display.setTextSize(2);
    display.print("--");
  } else {
    display.setTextSize(2);
    display.print(currentTemperature, 1);
    display.setTextSize(1);
    display.print("C");
  }

  // --- DO AM ---
  display.setTextSize(1);
  display.setCursor(72, 14);
  display.print("DO AM");

  display.setCursor(68, 26);
  if (isnan(currentHumidity)) {
    display.setTextSize(2);
    display.print("--");
  } else {
    display.setTextSize(2);
    display.print((int)currentHumidity);
    display.setTextSize(1);
    display.print("%");
  }

  display.drawLine(0, 42, 127, 42, SSD1306_WHITE);

  // ================= 3. DUOI: ANH SANG & RELAY =================
  display.drawLine(63, 43, 63, 63, SSD1306_WHITE);

  // --- ANH SANG ---
  display.setTextSize(1);
  display.setCursor(2, 45);
  display.print("ANH SANG");
  display.setCursor(2, 55);
  display.print(currentLight == HIGH ? "TOI" : "SANG");

  // --- TRANG THAI RELAY ---
  display.setTextSize(1);
  display.setCursor(68, 45);
  display.print("THIET BI");
  display.setCursor(68, 55);
  display.print(relayState ? "DANG BAT" : "DA TAT");

  display.display();
}

// ========== 8. DOC CAM BIEN, DIEU KHIEN AUTO & GHI LICH SU ==========
void readSensors() {
  float t = dht.readTemperature();
  float h = dht.readHumidity();
  int newLightState = digitalRead(LDR_PIN);

  float currentTemperature;
  float currentHumidity;
  int currentLight;

  if (xSemaphoreTake(sensorMutex, portMAX_DELAY) == pdTRUE) {
    if (!isnan(t) && !isnan(h)) {
      temperature = t;
      humidity = h;
    }

    lightState = newLightState;
    currentTemperature = temperature;
    currentHumidity = humidity;
    currentLight = lightState;

    xSemaphoreGive(sensorMutex);
  } else {
    return;
  }

  if (isnan(t) || isnan(h)) {
    Serial.println("Loi doc DHT11!");
  }

  // Logic che do TU DONG (Auto): Tu dong bat den/thiet bi khi Troi TOI (HIGH) hoac Nhiet do > 30C
  if (isAutoMode) {
    bool shouldTurnOn = (currentLight == HIGH) || (!isnan(currentTemperature) && currentTemperature > TEMP_THRESHOLD);
    if (shouldTurnOn != relayState) {
      applyRelayOutput(shouldTurnOn);
      Serial.printf("[AUTO] Tu dong %s thiet bi (Anh sang: %s | Nhiet do: %.1f C)\n",
                    shouldTurnOn ? "BAT" : "TAT",
                    currentLight == HIGH ? "TOI" : "SANG",
                    currentTemperature);
    }
  }

  char timeBuf[32];
  formatDateTime(time(nullptr), timeBuf, sizeof(timeBuf));

  Serial.print("[");
  Serial.print(timeBuf);
  Serial.print("] Nhiet do: ");
  if (isnan(currentTemperature)) {
    Serial.print("Loi");
  } else {
    Serial.print(currentTemperature, 1);
    Serial.print(" C");
  }

  Serial.print(" | Do am: ");
  if (isnan(currentHumidity)) {
    Serial.print("Loi");
  } else {
    Serial.print(currentHumidity, 1);
    Serial.print(" %");
  }

  Serial.print(" | LDR: ");
  Serial.print(currentLight == HIGH ? "TOI" : "SANG");
  Serial.printf(" | Mode: %s | Relay: %s\n", isAutoMode ? "AUTO" : "MANUAL", relayState ? "ON" : "OFF");

  updateOLED();

  // Kiem tra trang thai anh sang & gui Telegram khi thay doi
  if (currentLight != lastLightState) {
    if (lastLightState != -1) {
      String lightMessage = "THONG BAO ANH SANG\n";
      lightMessage += "Thoi gian: " + String(timeBuf) + "\n";
      
      if (currentLight == LOW) {
        lightMessage += "Trang thai: Troi SANG";
      } else {
        lightMessage += "Trang thai: Troi TOI";
      }
      if (isAutoMode) {
        lightMessage += "\n[Auto] Thiet bi: " + String(relayState ? "DANG BAT" : "DA TAT");
      }
      enqueueTelegramMessage(lightMessage.c_str());
    }
    lastLightState = currentLight;
  }

  // Gui du lieu thoi gian thuc len DTG IoT Hub
  if (WiFi.status() == WL_CONNECTED) {
    if (!isnan(currentTemperature)) {
      dtg.publish("temp_01", currentTemperature);
    }
    if (!isnan(currentHumidity)) {
      dtg.publish("humidity_01", currentHumidity);
    }
    dtg.publish("light_01", currentLight);
  }

  // Luu mau lich su kem dau thoi gian NTP vao LittleFS
  if (isTimeSynced() && isfinite(currentTemperature) && isfinite(currentHumidity)) {
    unsigned long nowMillis = millis();
    if (!initialHistorySaved || (nowMillis - lastHistorySaveTime >= HISTORY_INTERVAL)) {
      lastHistorySaveTime = nowMillis;
      initialHistorySaved = true;
      appendHistoryRecord((uint32_t)time(nullptr), currentTemperature, currentHumidity, currentLight);
    }
  }
}

// ========== FREERTOS: SENSOR TASK ==========
void sensorTask(void *parameter) {
  for (;;) {
    readSensors();
    vTaskDelay(pdMS_TO_TICKS(READ_INTERVAL));
  }
}

// ========== XU LY LENH TU TELEGRAM BOT ==========
void handleNewMessages(int numNewMessages) {
  for (int i = 0; i < numNewMessages; i++) {
    String chat_id = String(bot.messages[i].chat_id);
    if (chat_id != String(CHAT_ID)) {
      continue;
    }

    String text = bot.messages[i].text;
    text.trim();

    if (text == "/start" || text == "/help") {
      String helpMsg = "DANH SACH LENH HO TRO:\n";
      helpMsg += "/status - Xem nhiet do, do am, che do\n";
      helpMsg += "/history - Xem 5 mau lich su gan nhat\n";
      helpMsg += "/auto - Chuyen sang che do TU DONG\n";
      helpMsg += "/manual - Chuyen sang che do THU CONG\n";
      helpMsg += "/on - Bat thiet bi (chi che do Manual)\n";
      helpMsg += "/off - Tat thiet bi (chi che do Manual)\n";
      helpMsg += "/ip - Xem dia chi IP de vao Web Dashboard";
      enqueueTelegramMessage(helpMsg.c_str());
    } 
    else if (text == "/status") {
      float t = NAN, h = NAN;
      int l = HIGH;
      
      if (xSemaphoreTake(sensorMutex, pdMS_TO_TICKS(100)) == pdTRUE) {
        t = temperature;
        h = humidity;
        l = lightState;
        xSemaphoreGive(sensorMutex);
      }

      char timeBuf[32];
      formatDateTime(time(nullptr), timeBuf, sizeof(timeBuf));

      String statusMsg = "TRANG THAI HE THONG\n";
      statusMsg += "Thoi gian: " + String(timeBuf) + "\n";
      statusMsg += "Nhiet do: " + (isnan(t) ? String("Loi") : String(t, 1) + " C") + "\n";
      statusMsg += "Do am: " + (isnan(h) ? String("Loi") : String(h, 1) + " %") + "\n";
      statusMsg += "Anh sang: " + String(l == LOW ? "Troi SANG" : "Troi TOI") + "\n";
      statusMsg += "Che do: " + String(isAutoMode ? "TU DONG (Auto)" : "THU CONG (Manual)") + "\n";
      statusMsg += "Thiet bi: " + String(relayState ? "DANG BAT" : "DA TAT");
      
      enqueueTelegramMessage(statusMsg.c_str());
    } 
    else if (text == "/history") {
      String histMsg = "LICH SU DO (5 MAU GAN NHAT):\n";
      
      if (historyMutex != NULL && xSemaphoreTake(historyMutex, pdMS_TO_TICKS(150)) == pdTRUE) {
        if (historyCount == 0) {
          histMsg += "Chua co du lieu lich su nao duoc luu.";
        } else {
          size_t startIdx = (historyCount > 5) ? (historyCount - 5) : 0;
          for (size_t j = startIdx; j < historyCount; j++) {
            char shortTime[8];
            formatShortTime((time_t)historyBuffer[j].timestamp, shortTime, sizeof(shortTime));
            histMsg += String(shortTime) + " | " 
                     + String(historyBuffer[j].temperature, 1) + "C | " 
                     + String((int)historyBuffer[j].humidity) + "% | " 
                     + (historyBuffer[j].light == 0 ? "Sang" : "Toi") + "\n";
          }
        }
        xSemaphoreGive(historyMutex);
      } else {
        histMsg += "He thong dang ban ghi du lieu, vui long thu lai.";
      }
      
      enqueueTelegramMessage(histMsg.c_str());
    }
    else if (text == "/auto") {
      isAutoMode = true;
      Serial.println("[TELEGRAM] Nhan lenh /auto -> Chuyen sang che do TU DONG");
      enqueueTelegramMessage("CHE DO: Da chuyen sang TU DONG (Auto).");
    }
    else if (text == "/manual") {
      isAutoMode = false;
      Serial.println("[TELEGRAM] Nhan lenh /manual -> Chuyen sang che do THU CONG");
      enqueueTelegramMessage("CHE DO: Da chuyen sang THU CONG (Manual). Ban co the dung /on hoac /off.");
    }
    else if (text == "/on") {
      if (isAutoMode) {
        enqueueTelegramMessage("TU CHOI: He thong dang o che do TU DONG. Hay gui /manual truoc!");
      } else {
        applyRelayOutput(true);
        Serial.println("[TELEGRAM] Nhan lenh /on -> BAT thiet bi");
        enqueueTelegramMessage("DIEU KHIEN TELEGRAM: Da BAT thiet bi.");
      }
    }
    else if (text == "/off") {
      if (isAutoMode) {
        enqueueTelegramMessage("TU CHOI: He thong dang o che do TU DONG. Hay gui /manual truoc!");
      } else {
        applyRelayOutput(false);
        Serial.println("[TELEGRAM] Nhan lenh /off -> TAT thiet bi");
        enqueueTelegramMessage("DIEU KHIEN TELEGRAM: Da TAT thiet bi.");
      }
    }
    else if (text == "/ip" || text == "ip") {
      String ipMessage = "🌐 IP Web Dashboard cua ban la: http://" + WiFi.localIP().toString();
      enqueueTelegramMessage(ipMessage.c_str());
    }
  }
}

// ========== FREERTOS: TELEGRAM TASK ==========
void telegramTask(void *parameter) {
  TelegramMessage message;

  for (;;) {
    // 1. Gui cac tin nhan dang cho trong Queue
    while (xQueueReceive(telegramQueue, &message, pdMS_TO_TICKS(50)) == pdPASS) {
      if (WiFi.status() == WL_CONNECTED) {
        bool sent = bot.sendMessage(CHAT_ID, message.text, "");
        if (sent) {
          Serial.println("Telegram: Gui tin nhan thanh cong!");
        } else {
          Serial.println("Telegram: Gui tin nhan that bai!");
        }
        vTaskDelay(pdMS_TO_TICKS(200)); // Nghi ngan de giai phong bo dem SSL
      }
    }

    // 2. Dinh ky kiem tra lenh moi tu nguoi dung
    if (WiFi.status() == WL_CONNECTED && (millis() - lastBotCheckTime >= BOT_CHECK_INTERVAL)) {
      lastBotCheckTime = millis();
      int numNewMessages = bot.getUpdates(bot.last_message_received + 1);
      if (numNewMessages > 0) {
        handleNewMessages(numNewMessages);
      }
    }

    vTaskDelay(pdMS_TO_TICKS(100));
  }
}

// ========== KIEM TRA CANH BAO TELEGRAM ==========
void checkTelegramAlerts() {
  if (WiFi.status() != WL_CONNECTED) {
    return;
  }

  float currentTemperature;
  float currentHumidity;

  if (xSemaphoreTake(sensorMutex, portMAX_DELAY) == pdTRUE) {
    currentTemperature = temperature;
    currentHumidity = humidity;
    xSemaphoreGive(sensorMutex);
  } else {
    return;
  }

  char timeBuf[32];
  formatDateTime(time(nullptr), timeBuf, sizeof(timeBuf));

  if (!isnan(currentTemperature)) {
    if (currentTemperature > TEMP_THRESHOLD && !tempAlertSent) {
      String message = "CANH BAO NHIET DO CAO!\n";
      message += "Thoi gian: " + String(timeBuf) + "\n";
      message += "Nhiet do hien tai: " + String(currentTemperature, 1) + " C\n";
      message += "Nguong: 30 C";

      if (enqueueTelegramMessage(message.c_str())) {
        tempAlertSent = true;
      }
    }

    if (currentTemperature <= TEMP_THRESHOLD && tempAlertSent) {
      String normalMessage = "NHIET DO DA TRO VE BINH THUONG (" + String(timeBuf) + "): " + String(currentTemperature, 1) + " C";
      if (enqueueTelegramMessage(normalMessage.c_str())) {
        tempAlertSent = false;
      }
    }
  }

  if (!isnan(currentHumidity)) {
    if (currentHumidity > HUMIDITY_THRESHOLD && !humidityAlertSent) {
      String message = "CANH BAO DO AM CAO!\n";
      message += "Thoi gian: " + String(timeBuf) + "\n";
      message += "Do am hien tai: " + String(currentHumidity, 1) + " %\n";
      message += "Nguong: 80 %";

      if (enqueueTelegramMessage(message.c_str())) {
        humidityAlertSent = true;
      }
    }

    if (currentHumidity <= HUMIDITY_THRESHOLD && humidityAlertSent) {
      String normalMessage = "DO AM DA TRO VE BINH THUONG (" + String(timeBuf) + "): " + String(currentHumidity, 1) + " %";
      if (enqueueTelegramMessage(normalMessage.c_str())) {
        humidityAlertSent = false;
      }
    }
  }
}

// ========== IN THONG TIN BO NHO FREERTOS ==========
void printSystemMemory() {
  Serial.println("\n========== FREERTOS MEMORY MONITOR ==========");
  Serial.printf("CPU Freq: %lu MHz | Free Heap: %lu bytes\n", getCpuFrequencyMhz(), ESP.getFreeHeap());
  Serial.printf("Minimum Free Heap: %lu bytes\n", ESP.getMinFreeHeap());
  Serial.printf("Largest Free Block: %u bytes\n", heap_caps_get_largest_free_block(MALLOC_CAP_8BIT));

  if (sensorTaskHandle != NULL) {
    Serial.printf("SensorTask Stack High Water Mark: %u bytes\n", uxTaskGetStackHighWaterMark(sensorTaskHandle));
  }
  if (telegramTaskHandle != NULL) {
    Serial.printf("TelegramTask Stack High Water Mark: %u bytes\n", uxTaskGetStackHighWaterMark(telegramTaskHandle));
  }
  Serial.println("=============================================\n");
}

// ========== 9. SETUP ==========
void setup() {
  Serial.begin(115200);

  dtg.setLogStream(&Serial);
  dtg.setBootStream(&Serial);



  if (!LittleFS.begin(false)) {
    Serial.println("LittleFS mount that bai, dang thu format...");
    if (!LittleFS.begin(true)) {
      Serial.println("Loi: Khong khoi dong duoc LittleFS!");
    } else {
      littleFsReady = true;
      Serial.println("LittleFS da format va khoi dong thanh cong!");
    }
  } else {
    littleFsReady = true;
    Serial.println("LittleFS khoi dong thanh cong!");
  }

  telegramQueue = xQueueCreate(10, sizeof(TelegramMessage));
  sensorMutex = xSemaphoreCreateMutex();
  historyMutex = xSemaphoreCreateMutex();

  if (telegramQueue == NULL || sensorMutex == NULL || historyMutex == NULL) {
    Serial.println("Loi: Khong the khoi tao Queue/Mutex!");
    while (true) {
      delay(1000);
    }
  }

  loadHistoryFromFS();
  Serial.println("FreeRTOS Queue va Mutex da san sang!");

  pinMode(LDR_PIN, INPUT);
  pinMode(LED_PIN, OUTPUT);
  digitalWrite(LED_PIN, LOW);
  dht.begin();

  Wire.begin(21, 22);

  if (!display.begin(SSD1306_SWITCHCAPVCC, 0x3C)) {
    Serial.println("Khong tim thay OLED!");
  } else {
    display.clearDisplay();
    display.setTextSize(1);
    display.setTextColor(SSD1306_WHITE);
    display.setCursor(0, 0);
    display.println("Dang khoi dong...");
    display.display();
  }

  Serial.println("\nESP32 IoT Monitor");
  Serial.println("Khoi dong DTG IoT Hub...");

  dtg.begin(ssid, password);
  setCpuFrequencyMhz(240); // Khoi phuc xung nhip CPU len 240MHz (tranh loi Interrupt WDT do DTG ha xuong 80MHz)
  WiFi.setSleep(false);    // Tat che do tiet kiem pin WiFi de tranh rot goi Web/MQTT

  // Khoi dong WebServer
  server.on("/", HTTP_GET, handleRoot);
  server.on("/data", HTTP_GET, handleData);
  server.on("/mode", HTTP_POST, handleModeToggle);
  server.on("/mode", HTTP_GET, handleModeToggle);
  server.on("/toggle", HTTP_POST, handleToggle);
  server.on("/toggle", HTTP_GET, handleToggle);
  server.on("/history", HTTP_GET, handleHistory);
  server.on("/history/clear", HTTP_POST, handleClearHistory);
  server.on("/history/clear", HTTP_GET, handleClearHistory);
  server.onNotFound([]() {
    server.send(404, "text/plain", "Khong tim thay trang!");
  });
  server.begin();

  Serial.println("WebServer da khoi dong.");
  Serial.println("DTG dang ket noi WiFi va MQTT...");

  secured_client.setInsecure();
  secured_client.setTimeout(5); // Gioi han timeout SSL toi da 5 giay
  bot.longPoll = 0;             // Khong giu ket noi cho tranh nghen mang

  // Tao Telegram Task tren Core 0
  xTaskCreatePinnedToCore(telegramTask, "TelegramTask", 10240, NULL, 1, &telegramTaskHandle, 0);

  // Tao Sensor Task tren Core 0 (tach khoi Core 1 dang chay loop/WiFi/WebServer de tranh xung dot ngat DHT11)
  xTaskCreatePinnedToCore(sensorTask, "SensorTask", 6144, NULL, 1, &sensorTaskHandle, 0);

  lastReadTime = millis();
}

// ========== 10. LOOP ==========
void loop() {
  dtg.run();

  if (WiFi.status() == WL_CONNECTED) {
    if (!ntpConfigured) {
      configTime(GMT_OFFSET_SEC, DAYLIGHT_OFFSET_SEC, NTP_SERVER_1, NTP_SERVER_2, NTP_SERVER_3);
      ntpConfigured = true;
      Serial.println("[NTP] Dang dong bo thoi gian thuc (UTC+7)...");
    }

    if (!ntpSyncedPrinted && isTimeSynced()) {
      char timeBuf[32];
      formatDateTime(time(nullptr), timeBuf, sizeof(timeBuf));
      Serial.printf("[NTP] Dong bo thanh cong! Thoi gian hien tai: %s\n", timeBuf);
      ntpSyncedPrinted = true;
    }

    if (!ipPrinted) {
      Serial.println("\n=============================================");
      Serial.print("   Truy cap WebServer tai: http://");
      Serial.println(WiFi.localIP());
      Serial.println("=============================================\n");
      ipPrinted = true;
    }
    server.handleClient();
  } else {
    ipPrinted = false;
  }

  if (millis() - lastReadTime >= READ_INTERVAL) {
    lastReadTime = millis();
    checkTelegramAlerts();
  }

  if (millis() - lastMemoryPrintTime >= 10000) {
    lastMemoryPrintTime = millis();
    printSystemMemory();
  }

  vTaskDelay(pdMS_TO_TICKS(5));
}