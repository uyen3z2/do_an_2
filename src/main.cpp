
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
#include "freertos/semphr.h"
#include <LittleFS.h>
#include "esp_heap_caps.h"
#include <time.h>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <cstdlib>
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

// ========== 1. CAU HINH WIFI & NTP ==========
const char* ssid = WIFI_SSID;
const char* password = WIFI_PASS;

const long GMT_OFFSET_SEC = 7 * 3600;
const int DAYLIGHT_OFFSET_SEC = 0;
const char* NTP_SERVER_1 = "pool.ntp.org";
const char* NTP_SERVER_2 = "time.nist.gov";
const char* NTP_SERVER_3 = "time.google.com";
const time_t MIN_VALID_EPOCH = 1700000000;

// ========== 2. CAM BIEN & THIET BI ==========
#define DHTPIN 4
#define DHTTYPE DHT11
#define LDR_PIN 27
#define LED_PIN 2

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

bool oledReady = false;

// ========== 4. WEB SERVER & TELEGRAM ==========
WebServer server(80);
WiFiClientSecure secured_client;
UniversalTelegramBot bot(BOT_TOKEN, secured_client);

// ========== 5. LUU TRU LICH SU ==========
#define HISTORY_FILE "/history.csv"
#define HISTORY_TMP_FILE "/history.tmp"
#define HISTORY_BAK_FILE "/history.bak"

const size_t MAX_HISTORY_RECORDS = 30;
const unsigned long HISTORY_INTERVAL = 60000UL;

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
SemaphoreHandle_t controlMutex = NULL;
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
  snprintf(
    telegramMessage.text,
    sizeof(telegramMessage.text),
    "%s",
    message
  );

  if (xQueueSend(telegramQueue, &telegramMessage, 0) == pdPASS) {
    return true;
  }

  Serial.println("Telegram Queue day, khong the them tin nhan!");
  return false;
}

// ========== NGUONG CANH BAO & DIEU KHIEN ==========
const float TEMP_ON_THRESHOLD = 30.0;
const float TEMP_OFF_THRESHOLD = 29.0;
const float HUMIDITY_THRESHOLD = 80.0;

bool tempAlertSent = false;
bool humidityAlertSent = false;
bool ipPrinted = false;
bool ntpConfigured = false;
bool ntpSyncedPrinted = false;

// Duoc bao ve boi controlMutex
bool isAutoMode = true;
bool relayState = false;

// Duoc bao ve boi sensorMutex
float temperature = NAN;
float humidity = NAN;
int lightState = HIGH;
int lastLightState = -1;
unsigned long lastSuccessfulReadMillis = 0;

// ========== DTG TELEMETRY BUFFER ==========
// Moi datastream co co cho gui rieng.
// Neu mot datastream gui loi, cac datastream khac van co the gui thanh cong.
bool pendingTempPublish = false;
bool pendingHumPublish = false;
bool pendingLightPublish = false;

float pendingTemp = NAN;
float pendingHum = NAN;
int pendingLight = HIGH;

// Version giup tranh xoa nham mau moi khi dang gui mau cu
uint32_t tempPublishVersion = 0;
uint32_t humPublishVersion = 0;
uint32_t lightPublishVersion = 0;

unsigned long lastAlertCheckTime = 0;
const unsigned long READ_INTERVAL = 3000;

unsigned long lastMemoryPrintTime = 0;
unsigned long lastBotCheckTime = 0;
const unsigned long BOT_CHECK_INTERVAL = 4000;

// Trang thai gui telemetry cho OLED
// True: tat ca datastream duoc thu gui trong luot gan nhat deu thanh cong.
// Khong dong nghia voi viec server da xac nhan nhan du lieu.
std::atomic<bool> lastTelemetryBatchOk(false);

// ========== QUAN LY TRANG THAI DIEU KHIEN ==========
void getControlState(bool &autoOut, bool &relayOut) {
  autoOut = true;
  relayOut = false;

  if (controlMutex != NULL &&
      xSemaphoreTake(controlMutex, portMAX_DELAY) == pdTRUE) {
    autoOut = isAutoMode;
    relayOut = relayState;
    xSemaphoreGive(controlMutex);
  }
}

bool setAutoModeSafe(bool newAuto) {
  if (controlMutex != NULL &&
      xSemaphoreTake(controlMutex, portMAX_DELAY) == pdTRUE) {
    isAutoMode = newAuto;
    xSemaphoreGive(controlMutex);
    return true;
  }

  return false;
}

bool toggleAutoModeSafe(bool &newAutoOut, bool &relayOut) {
  if (controlMutex != NULL &&
      xSemaphoreTake(controlMutex, portMAX_DELAY) == pdTRUE) {
    isAutoMode = !isAutoMode;
    newAutoOut = isAutoMode;
    relayOut = relayState;
    xSemaphoreGive(controlMutex);
    return true;
  }

  return false;
}

bool setRelayManualSafe(bool newState) {
  bool success = false;

  if (controlMutex != NULL &&
      xSemaphoreTake(controlMutex, portMAX_DELAY) == pdTRUE) {
    if (!isAutoMode) {
      relayState = newState;
      digitalWrite(LED_PIN, relayState ? HIGH : LOW);
      success = true;
    }

    xSemaphoreGive(controlMutex);
  }

  return success;
}

bool toggleRelayManualSafe(bool &newRelayOut) {
  bool success = false;

  if (controlMutex != NULL &&
      xSemaphoreTake(controlMutex, portMAX_DELAY) == pdTRUE) {
    if (!isAutoMode) {
      relayState = !relayState;
      digitalWrite(LED_PIN, relayState ? HIGH : LOW);
      newRelayOut = relayState;
      success = true;
    } else {
      newRelayOut = relayState;
    }

    xSemaphoreGive(controlMutex);
  }

  return success;
}

void evaluateAutoRelaySafe(
  int currentLight,
  float currentTemp,
  bool &isAutoOut,
  bool &relayOut,
  bool &changedOut
) {
  isAutoOut = true;
  relayOut = false;
  changedOut = false;

  if (controlMutex == NULL ||
      xSemaphoreTake(controlMutex, portMAX_DELAY) != pdTRUE) {
    return;
  }

  isAutoOut = isAutoMode;

  if (isAutoMode) {
    bool shouldTurnOn = relayState;

    if (currentLight == HIGH) {
      shouldTurnOn = true;
    } else if (isfinite(currentTemp)) {
      if (currentTemp > TEMP_ON_THRESHOLD) {
        shouldTurnOn = true;
      } else if (currentTemp <= TEMP_OFF_THRESHOLD) {
        shouldTurnOn = false;
      }
    } else {
      // Nhiet do loi: giu trang thai Relay truoc do
      shouldTurnOn = relayState;
    }

    if (shouldTurnOn != relayState) {
      relayState = shouldTurnOn;
      digitalWrite(LED_PIN, relayState ? HIGH : LOW);
      changedOut = true;
    }
  }

  relayOut = relayState;
  xSemaphoreGive(controlMutex);
}

// ========== HAM TIEN ICH THOI GIAN NTP ==========
bool isTimeSynced() {
  return time(nullptr) >= MIN_VALID_EPOCH;
}

void formatDateTime(time_t rawTime, char *buffer, size_t bufferSize) {
  if (buffer == nullptr || bufferSize == 0) return;

  if (rawTime < MIN_VALID_EPOCH) {
    snprintf(buffer, bufferSize, "Chua dong bo NTP");
    return;
  }

  struct tm timeInfo;

  if (localtime_r(&rawTime, &timeInfo) == nullptr) {
    snprintf(buffer, bufferSize, "Loi thoi gian");
    return;
  }

  if (strftime(
        buffer,
        bufferSize,
        "%d/%m/%Y %H:%M:%S",
        &timeInfo
      ) == 0) {
    snprintf(buffer, bufferSize, "Loi dinh dang");
  }
}

void formatShortTime(time_t rawTime, char *buffer, size_t bufferSize) {
  if (buffer == nullptr || bufferSize == 0) return;

  if (rawTime < MIN_VALID_EPOCH) {
    snprintf(buffer, bufferSize, "--:--");
    return;
  }

  struct tm timeInfo;

  if (localtime_r(&rawTime, &timeInfo) == nullptr) {
    snprintf(buffer, bufferSize, "--:--");
    return;
  }

  if (strftime(buffer, bufferSize, "%H:%M", &timeInfo) == 0) {
    snprintf(buffer, bufferSize, "--:--");
  }
}

// ========== QUAN LY DU LIEU LICH SU LITTLEFS ==========
void loadHistoryFromFS() {
  if (!littleFsReady) return;

  auto loadFile = [](const char* path) -> bool {
    File file = LittleFS.open(path, "r");
    if (!file) return false;

    historyCount = 0;
    bool hasError = false;
    bool hasData = false;

    while (file.available()) {
      String line = file.readStringUntil('\n');
      line.trim();

      if (line.length() == 0) continue;

      hasData = true;

      unsigned long ts = 0;
      float t = NAN;
      float h = NAN;
      int l = 0;
      char extra;

      const char* timestampStart = line.c_str();

      if (!isdigit((unsigned char)timestampStart[0])) {
        hasError = true;
        break;
      }

      char* endPtr = nullptr;
      errno = 0;
      ts = strtoul(timestampStart, &endPtr, 10);

      if (errno != 0 ||
          endPtr == timestampStart ||
          *endPtr != ',' ||
          ts < (unsigned long)MIN_VALID_EPOCH ||
          ts >= 4000000000UL) {
        hasError = true;
        break;
      }

      if (sscanf(endPtr + 1, "%f,%f,%d%c", &t, &h, &l, &extra) != 3) {
        hasError = true;
        break;
      }

      if (!isfinite(t) || !isfinite(h) ||
          t < 0.0 || t > 50.0 ||
          h < 0.0 || h > 100.0 ||
          (l != 0 && l != 1)) {
        hasError = true;
        break;
      }

      HistoryRecord rec = {
        (uint32_t)ts,
        t,
        h,
        (uint8_t)l
      };

      if (historyCount < MAX_HISTORY_RECORDS) {
        historyBuffer[historyCount++] = rec;
      } else {
        memmove(
          &historyBuffer[0],
          &historyBuffer[1],
          (MAX_HISTORY_RECORDS - 1) * sizeof(HistoryRecord)
        );

        historyBuffer[MAX_HISTORY_RECORDS - 1] = rec;
      }
    }

    file.close();

    if (hasError || (hasData && historyCount == 0)) {
      historyCount = 0;
      return false;
    }

    return true;
  };

  bool dataLoadedToRAM = false;

  if (LittleFS.exists(HISTORY_FILE)) {
    if (loadFile(HISTORY_FILE)) {
      dataLoadedToRAM = true;
    }
  }

  if (dataLoadedToRAM) {
    if (LittleFS.exists(HISTORY_BAK_FILE)) {
      if (!LittleFS.remove(HISTORY_BAK_FILE)) {
        Serial.println("[History] Canh bao: Khong xoa duoc file .bak!");
      }
    }

    if (LittleFS.exists(HISTORY_TMP_FILE)) {
      if (!LittleFS.remove(HISTORY_TMP_FILE)) {
        Serial.println("[History] Canh bao: Khong xoa duoc file .tmp!");
      }
    }
  } else {
    Serial.println("[History] File chinh khong hop le. Dang thu phuc hoi...");

    if (LittleFS.exists(HISTORY_BAK_FILE) &&
        loadFile(HISTORY_BAK_FILE)) {
      dataLoadedToRAM = true;
      bool canRename = true;

      if (LittleFS.exists(HISTORY_FILE)) {
        if (!LittleFS.remove(HISTORY_FILE)) {
          Serial.println("[History] Loi: Khong the xoa file chinh bi loi!");
          canRename = false;
        }
      }

      if (canRename) {
        if (LittleFS.rename(HISTORY_BAK_FILE, HISTORY_FILE)) {
          Serial.println("[History] Da phuc hoi tu .bak!");
        } else {
          Serial.println("[History] Khong doi ten duoc .bak, du lieu van con trong RAM!");
        }
      }
    }

    if (!dataLoadedToRAM &&
        LittleFS.exists(HISTORY_TMP_FILE) &&
        loadFile(HISTORY_TMP_FILE)) {
      dataLoadedToRAM = true;
      bool canRename = true;

      if (LittleFS.exists(HISTORY_FILE)) {
        if (!LittleFS.remove(HISTORY_FILE)) {
          Serial.println("[History] Loi: Khong the xoa file chinh bi loi!");
          canRename = false;
        }
      }

      if (canRename) {
        if (LittleFS.rename(HISTORY_TMP_FILE, HISTORY_FILE)) {
          Serial.println("[History] Da phuc hoi tu .tmp!");
        } else {
          Serial.println("[History] Khong doi ten duoc .tmp, du lieu van con trong RAM!");
        }
      }
    }
  }

  if (!dataLoadedToRAM) {
    historyCount = 0;
    Serial.println("[History] Chua co lich su hoac tat ca file deu loi.");
  } else {
    Serial.printf(
      "[History] Da khoi phuc %u mau lich su vao RAM.\n",
      (unsigned int)historyCount
    );
  }
}

bool saveHistoryToFS() {
  if (!littleFsReady) return false;

  File file = LittleFS.open(HISTORY_TMP_FILE, "w");

  if (!file) {
    Serial.println("[History] Loi: Khong tao duoc file tam!");
    return false;
  }

  bool writeSuccess = true;
  size_t expectedSize = 0;

  for (size_t i = 0; i < historyCount; i++) {
    int bytesWritten = file.printf(
      "%lu,%.1f,%.1f,%u\n",
      (unsigned long)historyBuffer[i].timestamp,
      historyBuffer[i].temperature,
      historyBuffer[i].humidity,
      (unsigned int)historyBuffer[i].light
    );

    if (bytesWritten <= 0) {
      writeSuccess = false;
      break;
    }

    expectedSize += (size_t)bytesWritten;
  }

  file.flush();
  size_t writtenSize = file.size();
  file.close();

  if (!writeSuccess ||
      (historyCount > 0 && writtenSize != expectedSize)) {
    Serial.println("[History] Loi: Ghi file tam khong day du!");
    LittleFS.remove(HISTORY_TMP_FILE);
    return false;
  }

  if (LittleFS.exists(HISTORY_BAK_FILE)) {
    if (!LittleFS.remove(HISTORY_BAK_FILE)) {
      Serial.println("[History] Loi: Khong xoa duoc file backup cu!");
      return false;
    }
  }

  if (LittleFS.exists(HISTORY_FILE)) {
    if (!LittleFS.rename(HISTORY_FILE, HISTORY_BAK_FILE)) {
      Serial.println("[History] Loi: Khong tao duoc file backup!");
      return false;
    }
  }

  if (!LittleFS.rename(HISTORY_TMP_FILE, HISTORY_FILE)) {
    Serial.println("[History] Loi: Khong doi ten duoc file lich su! Dang rollback...");

    if (LittleFS.exists(HISTORY_BAK_FILE)) {
      if (!LittleFS.rename(HISTORY_BAK_FILE, HISTORY_FILE)) {
        Serial.println("[History] Loi nghiem trong: Khong phuc hoi duoc backup!");
      } else {
        Serial.println("[History] Da phuc hoi file backup.");
      }
    }

    return false;
  }

  if (LittleFS.exists(HISTORY_BAK_FILE)) {
    if (!LittleFS.remove(HISTORY_BAK_FILE)) {
      Serial.println("[History] Canh bao: Khong xoa duoc file backup!");
    }
  }

  return true;
}

void tryRecordHistoryPeriodic(
  uint32_t ts,
  float t,
  float h,
  int l,
  unsigned long nowMillis
) {
  if (historyMutex == NULL) return;

  if (xSemaphoreTake(historyMutex, pdMS_TO_TICKS(250)) != pdTRUE) {
    return;
  }

  if (!initialHistorySaved ||
      (nowMillis - lastHistorySaveTime >= HISTORY_INTERVAL)) {

    if (historyCount < MAX_HISTORY_RECORDS) {
      HistoryRecord rec = {
        ts,
        t,
        h,
        (uint8_t)(l ? 1 : 0)
      };

      historyBuffer[historyCount++] = rec;

      if (saveHistoryToFS()) {
        lastHistorySaveTime = nowMillis;
        initialHistorySaved = true;

        char timeBuf[32];
        formatDateTime((time_t)ts, timeBuf, sizeof(timeBuf));

        Serial.printf(
          "[History] Da luu mau #%u (%s | %.1f C | %.1f %% | LDR:%d)\n",
          (unsigned int)historyCount,
          timeBuf,
          t,
          h,
          l
        );
      } else {
        historyCount--;
      }
    } else {
      lastHistorySaveTime = nowMillis;
      initialHistorySaved = true;
      Serial.println("[History] Bo nho lich su da day, ngung ghi them!");
    }
  }

  xSemaphoreGive(historyMutex);
}

// ========== 6. GIAO DIEN WEB & API ==========
void handleRoot() {
  if (!littleFsReady) {
    server.send(
      503,
      "text/plain; charset=utf-8",
      "LittleFS chua san sang!"
    );
    return;
  }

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
  bool sensorFresh = false;

  if (xSemaphoreTake(sensorMutex, pdMS_TO_TICKS(50)) != pdTRUE) {
    server.send(503, "application/json", "{\"error\":\"Sensor data busy\"}");
    return;
  }

  currentTemperature = temperature;
  currentHumidity = humidity;
  currentLight = lightState;

  sensorFresh = (
    lastSuccessfulReadMillis != 0 &&
    (millis() - lastSuccessfulReadMillis < 10000)
  );

  xSemaphoreGive(sensorMutex);

  bool currentAuto = true;
  bool currentRelay = false;
  getControlState(currentAuto, currentRelay);

  size_t savedCount = 0;

  if (historyMutex != NULL &&
      xSemaphoreTake(historyMutex, pdMS_TO_TICKS(30)) == pdTRUE) {
    savedCount = historyCount;
    xSemaphoreGive(historyMutex);
  } else {
    server.send(503, "application/json", "{\"error\":\"History data busy\"}");
    return;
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
    "\"historyCount\":%u,\"maxHistory\":%u,\"historyIntervalSec\":%lu,\"sensorFresh\":%s}",
    tempBuffer,
    humBuffer,
    currentLight,
    currentAuto ? "true" : "false",
    currentRelay ? "true" : "false",
    synced ? (unsigned long)now : 0UL,
    timeStr,
    synced ? "true" : "false",
    (unsigned int)savedCount,
    (unsigned int)MAX_HISTORY_RECORDS,
    HISTORY_INTERVAL / 1000UL,
    sensorFresh ? "true" : "false"
  );

  if (length < 0 || (size_t)length >= sizeof(json)) {
    server.send(500, "application/json", "{\"error\":\"JSON generation failed\"}");
    return;
  }

  server.sendHeader("Cache-Control", "no-store");
  server.send(200, "application/json; charset=utf-8", json);
}

void handleModeToggle() {
  bool newAuto = true;
  bool currentRelay = false;

  if (!toggleAutoModeSafe(newAuto, currentRelay)) {
    server.send(
      503,
      "application/json; charset=utf-8",
      "{\"ok\":false,\"error\":\"He thong dang ban, khong the doi che do\"}"
    );
    return;
  }

  Serial.printf(
    "[WEB] Chuyen che do -> %s\n",
    newAuto ? "TU DONG (AUTO)" : "THU CONG (MANUAL)"
  );

  String msg = "CHUYEN CHE DO (WEB)\nChe do hien tai: ";
  msg += newAuto ? "TU DONG (AUTO)" : "THU CONG (MANUAL)";
  enqueueTelegramMessage(msg.c_str());

  char resp[96];

  snprintf(
    resp,
    sizeof(resp),
    "{\"ok\":true,\"autoMode\":%s,\"relay\":%s}",
    newAuto ? "true" : "false",
    currentRelay ? "true" : "false"
  );

  server.sendHeader("Cache-Control", "no-store");
  server.send(200, "application/json; charset=utf-8", resp);
}

void handleToggle() {
  bool newRelay = false;

  if (!toggleRelayManualSafe(newRelay)) {
    server.sendHeader("Cache-Control", "no-store");
    server.send(
      409,
      "application/json; charset=utf-8",
      "{\"ok\":false,\"error\":\"Dang o che do TU DONG (Auto). Hay chuyen sang THU CONG (Manual) truoc!\"}"
    );
    return;
  }

  Serial.printf(
    "[WEB] Dieu khien thu cong -> %s\n",
    newRelay ? "BAT" : "TAT"
  );

  String msg = "DIEU KHIEN THU CONG (WEB)\nTrang thai thiet bi: ";
  msg += newRelay ? "DANG BAT" : "DA TAT";
  enqueueTelegramMessage(msg.c_str());

  char resp[96];

  snprintf(
    resp,
    sizeof(resp),
    "{\"ok\":true,\"autoMode\":false,\"relay\":%s}",
    newRelay ? "true" : "false"
  );

  server.sendHeader("Cache-Control", "no-store");
  server.send(200, "application/json; charset=utf-8", resp);
}

void handleHistory() {
  if (historyMutex == NULL ||
      xSemaphoreTake(historyMutex, pdMS_TO_TICKS(150)) != pdTRUE) {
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

    if (itemLen > 0 && (size_t)itemLen < sizeof(itemBuf)) {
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

void handleExportCSV() {
  if (historyMutex == NULL ||
      xSemaphoreTake(historyMutex, pdMS_TO_TICKS(200)) != pdTRUE) {
    server.send(503, "text/plain", "He thong ban, thu lai sau.");
    return;
  }

  server.setContentLength(CONTENT_LENGTH_UNKNOWN);
  server.sendHeader(
    "Content-Disposition",
    "attachment; filename=\"history.csv\""
  );
  server.sendHeader("Cache-Control", "no-store");

  server.send(
    200,
    "text/csv; charset=utf-8",
    "Timestamp,Datetime,Temperature(C),Humidity(%),LightStatus\n"
  );

  char chunkBuf[512];
  size_t offset = 0;

  for (size_t i = 0; i < historyCount; i++) {
    char timeBuf[32];

    formatDateTime(
      (time_t)historyBuffer[i].timestamp,
      timeBuf,
      sizeof(timeBuf)
    );

    char itemBuf[128];

    int itemLen = snprintf(
      itemBuf,
      sizeof(itemBuf),
      "%lu,%s,%.1f,%.1f,%s\n",
      (unsigned long)historyBuffer[i].timestamp,
      timeBuf,
      historyBuffer[i].temperature,
      historyBuffer[i].humidity,
      historyBuffer[i].light == 0 ? "LOW(Sang)" : "HIGH(Toi)"
    );

    if (itemLen > 0 && (size_t)itemLen < sizeof(itemBuf)) {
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

  server.sendContent("");
  xSemaphoreGive(historyMutex);
}

void handleClearHistory() {
  if (historyMutex == NULL ||
      xSemaphoreTake(historyMutex, pdMS_TO_TICKS(200)) != pdTRUE) {
    server.send(503, "application/json", "{\"error\":\"History busy\"}");
    return;
  }

  if (!littleFsReady) {
    xSemaphoreGive(historyMutex);
    server.send(503, "application/json", "{\"error\":\"LittleFS chua san sang\"}");
    return;
  }

  bool success = true;

  if (LittleFS.exists(HISTORY_BAK_FILE)) {
    success = LittleFS.remove(HISTORY_BAK_FILE);
  }

  if (success && LittleFS.exists(HISTORY_TMP_FILE)) {
    success = LittleFS.remove(HISTORY_TMP_FILE);
  }

  if (success && LittleFS.exists(HISTORY_FILE)) {
    success = LittleFS.remove(HISTORY_FILE);
  }

  if (success) {
    historyCount = 0;
    initialHistorySaved = false;
    lastHistorySaveTime = 0;

    Serial.println("[History] Da xoa toan bo du lieu lich su!");

    server.sendHeader("Cache-Control", "no-store");
    server.send(200, "application/json; charset=utf-8", "{\"ok\":true}");
  } else {
    Serial.println("[History] Loi trong qua trinh xoa file Flash!");

    server.send(
      500,
      "application/json; charset=utf-8",
      "{\"error\":\"Xoa file Flash that bai\"}"
    );
  }

  xSemaphoreGive(historyMutex);
}


// ========== 7. CAP NHAT OLED ==========
void updateOLED() {
  if (!oledReady || sensorMutex == NULL) return;

  // ===== 1. LAY DU LIEU CAM BIEN =====
  float currentTemperature = NAN;
  float currentHumidity = NAN;
  int currentLight = HIGH;
  bool isFresh = false;

  if (xSemaphoreTake(sensorMutex, pdMS_TO_TICKS(50)) == pdTRUE) {
    currentTemperature = temperature;
    currentHumidity = humidity;
    currentLight = lightState;

    isFresh = (
      lastSuccessfulReadMillis != 0 &&
      (millis() - lastSuccessfulReadMillis < 10000)
    );

    xSemaphoreGive(sensorMutex);
  } else {
    return;
  }

  // ===== 2. LAY TRANG THAI DIEU KHIEN =====
  bool currentAuto = true;
  bool currentRelay = false;

  getControlState(currentAuto, currentRelay);

  // ===== 3. LAY THOI GIAN =====
  char timeBuf[8];
  formatShortTime(time(nullptr), timeBuf, sizeof(timeBuf));

  // ===== 4. BAT DAU VE OLED =====
  display.clearDisplay();
  display.setTextColor(SSD1306_WHITE);
  display.setTextWrap(false);

  // ------------------------------------------------
  // HEADER: TEN HE THONG + DTG + NTP + WIFI
  // ------------------------------------------------
  display.setTextSize(1);

  display.setCursor(0, 0);
  display.print("ESP32 MON");

  // Trang thai gui telemetry
  display.setCursor(56, 0);
  display.print(
    lastTelemetryBatchOk.load() ? "TX+" : "TX-"
  );

  // Thoi gian NTP
  display.setCursor(79, 0);
  display.print(timeBuf);

  // Bieu tuong Wi-Fi giong dien thoai
  if (WiFi.status() == WL_CONNECTED) {

    // Song Wi-Fi
    display.drawLine(111, 2, 114, 0, SSD1306_WHITE);
    display.drawLine(114, 0, 121, 0, SSD1306_WHITE);
    display.drawLine(121, 0, 125, 3, SSD1306_WHITE);

    display.drawLine(114, 5, 117, 3, SSD1306_WHITE);
    display.drawLine(117, 3, 120, 3, SSD1306_WHITE);
    display.drawLine(120, 3, 123, 5, SSD1306_WHITE);

    display.drawLine(117, 8, 119, 6, SSD1306_WHITE);
    display.drawLine(119, 6, 121, 8, SSD1306_WHITE);

    display.fillCircle(119, 10, 1, SSD1306_WHITE);

  } else {

    // Bieu tuong Wi-Fi khi mat ket noi
    display.drawLine(111, 2, 114, 0, SSD1306_WHITE);
    display.drawLine(114, 0, 121, 0, SSD1306_WHITE);
    display.drawLine(121, 0, 125, 3, SSD1306_WHITE);

    display.drawLine(114, 5, 117, 3, SSD1306_WHITE);
    display.drawLine(117, 3, 120, 3, SSD1306_WHITE);
    display.drawLine(120, 3, 123, 5, SSD1306_WHITE);

    display.drawLine(117, 8, 119, 6, SSD1306_WHITE);
    display.drawLine(119, 6, 121, 8, SSD1306_WHITE);

    display.fillCircle(119, 10, 1, SSD1306_WHITE);

    // Gach cheo bieu thi mat Wi-Fi
    display.drawLine(111, 0, 126, 11, SSD1306_WHITE);
  }

  // Duong phan cach Header
  display.drawLine(0, 11, 127, 11, SSD1306_WHITE);

  // ------------------------------------------------
  // KHU VUC GIUA: NHIET DO VA DO AM
  // ------------------------------------------------

  // Duong phan chia hai cot
  display.drawLine(64, 12, 64, 42, SSD1306_WHITE);

  display.setTextSize(1);

  // ===== NHIET DO =====
  display.setCursor(2, 14);
  display.print("NHIET DO");

  if (!isFresh) {
    display.print("!");
  }

  display.setTextSize(2);
  display.setCursor(1, 25);

  if (isfinite(currentTemperature)) {
    display.print(currentTemperature, 1);
  } else {
    display.print("--");
  }

  // Ve dau do bang do hoa
  display.drawCircle(51, 28, 2, SSD1306_WHITE);

  // Chu C
  display.setTextSize(1);
  display.setCursor(56, 27);
  display.print("C");

  // ===== DO AM =====
  display.setTextSize(1);
  display.setCursor(70, 14);
  display.print("DO AM");

  if (!isFresh) {
    display.print("!");
  }

  display.setTextSize(2);
  display.setCursor(69, 25);

  if (isfinite(currentHumidity)) {
    display.print((int)currentHumidity);
  } else {
    display.print("--");
  }

  // Don vi %
  display.setTextSize(1);
  display.setCursor(108, 29);
  display.print("%");

  // Duong phan cach khu vuc giua va duoi
  display.drawLine(0, 43, 127, 43, SSD1306_WHITE);

  // ------------------------------------------------
  // KHU VUC DUOI: ANH SANG + MODE + DAU RA
  // ------------------------------------------------

  display.setTextSize(1);

  // Cot 1: Anh sang
  display.setCursor(0, 46);
  display.print("LDR");

  display.setCursor(0, 56);
  display.print(currentLight == HIGH ? "TOI" : "SANG");

  // Cot 2: Che do
  display.setCursor(43, 46);
  display.print("MODE");

  display.setCursor(43, 56);
  display.print(currentAuto ? "AUTO" : "MAN");

  // Cot 3: Trang thai dau ra
  display.setCursor(89, 46);
  display.print("OUT");

  display.setCursor(89, 56);
  display.print(currentRelay ? "ON" : "OFF");

  // Hien thi toan bo noi dung len OLED
  display.display();
}


// ========== 8. DOC CAM BIEN, DIEU KHIEN AUTO & GHI LICH SU ==========
void readSensors() {
  float t = dht.readTemperature();
  float h = dht.readHumidity();
  int newLightState = digitalRead(LDR_PIN);

  bool readSuccess = (
    isfinite(t) &&
    isfinite(h) &&
    t >= 0.0 && t <= 50.0 &&
    h >= 0.0 && h <= 100.0
  );

  float currentTemperature;
  float currentHumidity;
  int currentLight;

  unsigned long currentReadMillis = millis();
  unsigned long localLastSuccessfulRead = 0;

  if (xSemaphoreTake(sensorMutex, portMAX_DELAY) == pdTRUE) {
    if (readSuccess) {
      temperature = t;
      humidity = h;
      lastSuccessfulReadMillis = currentReadMillis;

      // Cap nhat bo dem gui nhiet do va do am khi DHT doc thanh cong
      pendingTemp = t;
      pendingHum = h;

      pendingTempPublish = true;
      pendingHumPublish = true;

      tempPublishVersion++;
      humPublishVersion++;
    }

    lightState = newLightState;

    // LDR duoc gui doc lap voi DHT11
    pendingLight = lightState;
    pendingLightPublish = true;
    lightPublishVersion++;

    currentTemperature = temperature;
    currentHumidity = humidity;
    currentLight = lightState;

    localLastSuccessfulRead = lastSuccessfulReadMillis;

    xSemaphoreGive(sensorMutex);
  } else {
    return;
  }

  if (!readSuccess) {
    Serial.println("Loi doc DHT11!");
  }

  bool currentAuto = true;
  bool currentRelay = false;
  bool autoRelayChanged = false;

  float tempForControl = (
    localLastSuccessfulRead != 0 &&
    currentReadMillis - localLastSuccessfulRead < 10000
  ) ? currentTemperature : NAN;

  evaluateAutoRelaySafe(
    currentLight,
    tempForControl,
    currentAuto,
    currentRelay,
    autoRelayChanged
  );

  if (autoRelayChanged) {
    Serial.printf(
      "[AUTO] Tu dong %s thiet bi (Anh sang: %s | Nhiet do: %.1f C)\n",
      currentRelay ? "BAT" : "TAT",
      currentLight == HIGH ? "TOI" : "SANG",
      tempForControl
    );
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

  Serial.printf(
    " | Mode: %s | Relay: %s\n",
    currentAuto ? "AUTO" : "MANUAL",
    currentRelay ? "ON" : "OFF"
  );

  updateOLED();

  if (currentLight != lastLightState) {
    if (lastLightState != -1) {
      String lightMessage = "THONG BAO ANH SANG\n";
      lightMessage += "Thoi gian: " + String(timeBuf) + "\n";

      if (currentLight == LOW) {
        lightMessage += "Trang thai: Troi SANG";
      } else {
        lightMessage += "Trang thai: Troi TOI";
      }

      if (currentAuto) {
        lightMessage += "\n[Auto] Thiet bi: ";
        lightMessage += currentRelay ? "DANG BAT" : "DA TAT";
      }

      enqueueTelegramMessage(lightMessage.c_str());
    }

    lastLightState = currentLight;
  }

  if (readSuccess && isTimeSynced()) {
    tryRecordHistoryPeriodic(
      (uint32_t)time(nullptr),
      t,
      h,
      currentLight,
      millis()
    );
  }
}

// ========== FREERTOS: SENSOR TASK ==========
void sensorTask(void *parameter) {
  for (;;) {
    readSensors();
    vTaskDelay(pdMS_TO_TICKS(READ_INTERVAL));
  }
}

// ========== XU LY LENH TELEGRAM ==========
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
      helpMsg += "/ip - Xem dia chi IP Web Dashboard";

      enqueueTelegramMessage(helpMsg.c_str());
    }
    else if (text == "/status") {
      float t = NAN;
      float h = NAN;
      int l = HIGH;

      if (sensorMutex == NULL ||
          xSemaphoreTake(sensorMutex, pdMS_TO_TICKS(100)) != pdTRUE) {
        enqueueTelegramMessage(
          "He thong dang ban cap nhat cam bien, vui long thu lai lenh /status."
        );
        continue;
      }

      t = temperature;
      h = humidity;
      l = lightState;

      xSemaphoreGive(sensorMutex);

      bool currentAuto = true;
      bool currentRelay = false;
      getControlState(currentAuto, currentRelay);

      char timeBuf[32];
      formatDateTime(time(nullptr), timeBuf, sizeof(timeBuf));

      String statusMsg = "TRANG THAI HE THONG\n";
      statusMsg += "Thoi gian: " + String(timeBuf) + "\n";
      statusMsg += "Nhiet do: ";
      statusMsg += isnan(t) ? "Loi\n" : String(t, 1) + " C\n";
      statusMsg += "Do am: ";
      statusMsg += isnan(h) ? "Loi\n" : String(h, 1) + " %\n";
      statusMsg += "Anh sang: ";
      statusMsg += (l == LOW ? "Troi SANG\n" : "Troi TOI\n");
      statusMsg += "Che do: ";
      statusMsg += currentAuto ? "TU DONG (Auto)\n" : "THU CONG (Manual)\n";
      statusMsg += "Thiet bi: ";
      statusMsg += currentRelay ? "DANG BAT" : "DA TAT";

      enqueueTelegramMessage(statusMsg.c_str());
    }
    else if (text == "/history") {
      String histMsg = "LICH SU DO (5 MAU GAN NHAT):\n";

      if (historyMutex != NULL &&
          xSemaphoreTake(historyMutex, pdMS_TO_TICKS(150)) == pdTRUE) {
        if (historyCount == 0) {
          histMsg += "Chua co du lieu lich su nao duoc luu.";
        } else {
          size_t startIdx = (historyCount > 5) ? (historyCount - 5) : 0;

          for (size_t j = startIdx; j < historyCount; j++) {
            char shortTime[8];

            formatShortTime(
              (time_t)historyBuffer[j].timestamp,
              shortTime,
              sizeof(shortTime)
            );

            histMsg += String(shortTime) + " | "
                     + String(historyBuffer[j].temperature, 1) + "C | "
                     + String((int)historyBuffer[j].humidity) + "% | "
                     + (historyBuffer[j].light == 0 ? "Sang" : "Toi")
                     + "\n";
          }
        }

        xSemaphoreGive(historyMutex);
      } else {
        histMsg += "He thong dang ban ghi du lieu, vui long thu lai.";
      }

      enqueueTelegramMessage(histMsg.c_str());
    }
    else if (text == "/auto") {
      if (setAutoModeSafe(true)) {
        Serial.println("[TELEGRAM] Chuyen sang che do TU DONG");
        enqueueTelegramMessage("CHE DO: Da chuyen sang TU DONG (Auto).");
      } else {
        enqueueTelegramMessage("Loi: He thong dang ban, khong the doi che do.");
      }
    }
    else if (text == "/manual") {
      if (setAutoModeSafe(false)) {
        Serial.println("[TELEGRAM] Chuyen sang che do THU CONG");
        enqueueTelegramMessage(
          "CHE DO: Da chuyen sang THU CONG (Manual). Ban co the dung /on hoac /off."
        );
      } else {
        enqueueTelegramMessage("Loi: He thong dang ban, khong the doi che do.");
      }
    }
    else if (text == "/on") {
      if (!setRelayManualSafe(true)) {
        enqueueTelegramMessage(
          "TU CHOI: He thong dang o che do TU DONG. Hay gui /manual truoc!"
        );
      } else {
        Serial.println("[TELEGRAM] Nhan lenh /on -> BAT thiet bi");
        enqueueTelegramMessage("DIEU KHIEN TELEGRAM: Da BAT thiet bi.");
      }
    }
    else if (text == "/off") {
      if (!setRelayManualSafe(false)) {
        enqueueTelegramMessage(
          "TU CHOI: He thong dang o che do TU DONG. Hay gui /manual truoc!"
        );
      } else {
        Serial.println("[TELEGRAM] Nhan lenh /off -> TAT thiet bi");
        enqueueTelegramMessage("DIEU KHIEN TELEGRAM: Da TAT thiet bi.");
      }
    }
    else if (text == "/ip" || text == "ip") {
      String ipMessage =
        "IP Web Dashboard cua ban la: http://" +
        WiFi.localIP().toString();

      enqueueTelegramMessage(ipMessage.c_str());
    }
  }
}

// ========== FREERTOS: TELEGRAM TASK ==========
void telegramTask(void *parameter) {
  TelegramMessage message;
  int errorCount = 0;

  for (;;) {
    while (xQueuePeek(
             telegramQueue,
             &message,
             pdMS_TO_TICKS(50)
           ) == pdPASS) {

      if (WiFi.status() == WL_CONNECTED) {
        bool sent = bot.sendMessage(CHAT_ID, message.text, "");

        if (sent) {
          Serial.println("Telegram: Gui tin nhan thanh cong!");
          xQueueReceive(telegramQueue, &message, 0);
          errorCount = 0;
        } else {
          errorCount++;

          Serial.printf(
            "Telegram: Gui tin nhan that bai! (Lan %d).\n",
            errorCount
          );

          if (errorCount >= 5) {
            static int droppedMessages = 0;
            droppedMessages++;

            Serial.printf(
              "Telegram: Loai bo tin nhan do loi qua nhieu lan! (Tong so tin bi bo: %d)\n",
              droppedMessages
            );

            xQueueReceive(telegramQueue, &message, 0);
            errorCount = 0;
          } else {
            int backoffTime = errorCount * 1000;
            vTaskDelay(pdMS_TO_TICKS(backoffTime));
            break;
          }
        }
      } else {
        break;
      }
    }

    if (WiFi.status() == WL_CONNECTED &&
        (millis() - lastBotCheckTime >= BOT_CHECK_INTERVAL)) {
      lastBotCheckTime = millis();

      int numNewMessages =
        bot.getUpdates(bot.last_message_received + 1);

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
  unsigned long lastSuccessTime;

  if (xSemaphoreTake(sensorMutex, portMAX_DELAY) == pdTRUE) {
    currentTemperature = temperature;
    currentHumidity = humidity;
    lastSuccessTime = lastSuccessfulReadMillis;
    xSemaphoreGive(sensorMutex);
  } else {
    return;
  }

  if (lastSuccessTime == 0 ||
      millis() - lastSuccessTime > 10000) {
    return;
  }

  char timeBuf[32];
  formatDateTime(time(nullptr), timeBuf, sizeof(timeBuf));

  if (isfinite(currentTemperature)) {
    if (currentTemperature > TEMP_ON_THRESHOLD && !tempAlertSent) {
      String message = "CANH BAO NHIET DO CAO!\n";
      message += "Thoi gian: " + String(timeBuf) + "\n";
      message += "Nhiet do hien tai: ";
      message += String(currentTemperature, 1) + " C\n";
      message += "Nguong: 30 C";

      if (enqueueTelegramMessage(message.c_str())) {
        tempAlertSent = true;
      }
    }

    if (currentTemperature <= TEMP_OFF_THRESHOLD && tempAlertSent) {
      String normalMessage =
        "NHIET DO DA TRO VE BINH THUONG (" +
        String(timeBuf) + "): " +
        String(currentTemperature, 1) + " C";

      if (enqueueTelegramMessage(normalMessage.c_str())) {
        tempAlertSent = false;
      }
    }
  }

  if (isfinite(currentHumidity)) {
    if (currentHumidity > HUMIDITY_THRESHOLD && !humidityAlertSent) {
      String message = "CANH BAO DO AM CAO!\n";
      message += "Thoi gian: " + String(timeBuf) + "\n";
      message += "Do am hien tai: ";
      message += String(currentHumidity, 1) + " %\n";
      message += "Nguong: 80 %";

      if (enqueueTelegramMessage(message.c_str())) {
        humidityAlertSent = true;
      }
    }

    if (currentHumidity <= HUMIDITY_THRESHOLD &&
        humidityAlertSent) {
      String normalMessage =
        "DO AM DA TRO VE BINH THUONG (" +
        String(timeBuf) + "): " +
        String(currentHumidity, 1) + " %";

      if (enqueueTelegramMessage(normalMessage.c_str())) {
        humidityAlertSent = false;
      }
    }
  }
}

// ========== IN THONG TIN BO NHO FREERTOS ==========
void printSystemMemory() {
  Serial.println("\n========== FREERTOS MEMORY MONITOR ==========");

  Serial.printf(
    "CPU Freq: %u MHz | Free Heap: %u bytes\n",
    (unsigned int)getCpuFrequencyMhz(),
    (unsigned int)ESP.getFreeHeap()
  );

  Serial.printf(
    "Minimum Free Heap: %u bytes\n",
    (unsigned int)ESP.getMinFreeHeap()
  );

  Serial.printf(
    "Largest Free Block: %u bytes\n",
    (unsigned int)heap_caps_get_largest_free_block(MALLOC_CAP_8BIT)
  );

  if (sensorTaskHandle != NULL) {
    Serial.printf(
      "SensorTask Stack High Water Mark: %u bytes\n",
      (unsigned int)uxTaskGetStackHighWaterMark(sensorTaskHandle)
    );
  }

  if (telegramTaskHandle != NULL) {
    Serial.printf(
      "TelegramTask Stack High Water Mark: %u bytes\n",
      (unsigned int)uxTaskGetStackHighWaterMark(telegramTaskHandle)
    );
  }

  Serial.println("=============================================\n");
}

// ========== 9. SETUP ==========
void setup() {
  Serial.begin(115200);

  dtg.setLogStream(&Serial);
  dtg.setBootStream(&Serial);

  if (!LittleFS.begin(false)) {
    delay(100);

    if (!LittleFS.begin(false)) {
      Serial.println("Loi: Khong khoi dong duoc LittleFS!");
    } else {
      littleFsReady = true;
      Serial.println("LittleFS khoi dong thanh cong!");
    }
  } else {
    littleFsReady = true;
    Serial.println("LittleFS khoi dong thanh cong!");
  }

  telegramQueue = xQueueCreate(10, sizeof(TelegramMessage));
  sensorMutex = xSemaphoreCreateMutex();
  controlMutex = xSemaphoreCreateMutex();
  historyMutex = xSemaphoreCreateMutex();

  if (telegramQueue == NULL ||
      sensorMutex == NULL ||
      controlMutex == NULL ||
      historyMutex == NULL) {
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
  relayState = false;

  dht.begin();

  Wire.begin(21, 22);

  if (!display.begin(SSD1306_SWITCHCAPVCC, 0x3C)) {
    Serial.println("Khong tim thay OLED! Bo qua hien thi OLED.");
    oledReady = false;
  } else {
    oledReady = true;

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

  setCpuFrequencyMhz(240);
  WiFi.setSleep(false);

  server.on("/", HTTP_GET, handleRoot);
  server.on("/data", HTTP_GET, handleData);
  server.on("/mode", HTTP_POST, handleModeToggle);
  server.on("/toggle", HTTP_POST, handleToggle);
  server.on("/history", HTTP_GET, handleHistory);
  server.on("/history/csv", HTTP_GET, handleExportCSV);
  server.on("/history/clear", HTTP_POST, handleClearHistory);

  server.onNotFound([]() {
    server.send(404, "text/plain", "Khong tim thay trang!");
  });

  server.begin();

  Serial.println("WebServer da khoi dong (Mang LAN hoat dong).");
  Serial.println("DTG dang khoi tao tien trinh ket noi WiFi va MQTT...");

  // Luu y: Khong xac minh chung chi TLS/SSL trong ban prototype nay
  secured_client.setInsecure();
  secured_client.setTimeout(5000);
  bot.longPoll = 0;

  BaseType_t telegramResult = xTaskCreatePinnedToCore(
    telegramTask,
    "TelegramTask",
    10240,
    NULL,
    1,
    &telegramTaskHandle,
    0
  );

  BaseType_t sensorResult = xTaskCreatePinnedToCore(
    sensorTask,
    "SensorTask",
    6144,
    NULL,
    1,
    &sensorTaskHandle,
    0
  );

  if (telegramResult != pdPASS ||
      sensorResult != pdPASS) {
    Serial.println("Loi: Khong the khoi tao FreeRTOS Task!");

    if (telegramResult == pdPASS &&
        telegramTaskHandle != NULL) {
      vTaskDelete(telegramTaskHandle);
    }

    if (sensorResult == pdPASS &&
        sensorTaskHandle != NULL) {
      vTaskDelete(sensorTaskHandle);
    }

    while (true) {
      delay(1000);
    }
  }

  lastAlertCheckTime = millis();
}

// ========== 10. LOOP (CORE 1) ==========
void loop() {
  dtg.run();

  static unsigned long lastWiFiCheck = 0;

  if (WiFi.status() == WL_CONNECTED) {

    // Lay ban sao cac datastream dang cho gui
    bool shouldPublishTemp = false;
    bool shouldPublishHum = false;
    bool shouldPublishLight = false;

    float pubT = NAN;
    float pubH = NAN;
    int pubL = HIGH;

    uint32_t tempVersion = 0;
    uint32_t humVersion = 0;
    uint32_t lightVersion = 0;

    if (xSemaphoreTake(sensorMutex, pdMS_TO_TICKS(20)) == pdTRUE) {
      shouldPublishTemp = pendingTempPublish;
      shouldPublishHum = pendingHumPublish;
      shouldPublishLight = pendingLightPublish;

      pubT = pendingTemp;
      pubH = pendingHum;
      pubL = pendingLight;

      tempVersion = tempPublishVersion;
      humVersion = humPublishVersion;
      lightVersion = lightPublishVersion;

      xSemaphoreGive(sensorMutex);
    }

    bool attemptedPublish = false;
    bool allPublishSuccess = true;

    // ===== GUI NHIET DO =====
    if (shouldPublishTemp) {
      attemptedPublish = true;

      if (dtg.publish("temp_01", pubT)) {
        if (xSemaphoreTake(sensorMutex, pdMS_TO_TICKS(20)) == pdTRUE) {
          if (tempPublishVersion == tempVersion) {
            pendingTempPublish = false;
          }

          xSemaphoreGive(sensorMutex);
        } else {
          allPublishSuccess = false;
        }
      } else {
        allPublishSuccess = false;
      }
    }

    // ===== GUI DO AM =====
    if (shouldPublishHum) {
      attemptedPublish = true;

      if (dtg.publish("humidity_01", pubH)) {
        if (xSemaphoreTake(sensorMutex, pdMS_TO_TICKS(20)) == pdTRUE) {
          if (humPublishVersion == humVersion) {
            pendingHumPublish = false;
          }

          xSemaphoreGive(sensorMutex);
        } else {
          allPublishSuccess = false;
        }
      } else {
        allPublishSuccess = false;
      }
    }

    // ===== GUI ANH SANG =====
    if (shouldPublishLight) {
      attemptedPublish = true;

      if (dtg.publish("light_01", pubL)) {
        if (xSemaphoreTake(sensorMutex, pdMS_TO_TICKS(20)) == pdTRUE) {
          if (lightPublishVersion == lightVersion) {
            pendingLightPublish = false;
          }

          xSemaphoreGive(sensorMutex);
        } else {
          allPublishSuccess = false;
        }
      } else {
        allPublishSuccess = false;
      }
    }

    // Chi cap nhat trang thai khi co it nhat mot datastream duoc thu gui
    if (attemptedPublish) {
      lastTelemetryBatchOk.store(allPublishSuccess);
    }

    // Cau hinh NTP
    if (!ntpConfigured) {
      configTime(
        GMT_OFFSET_SEC,
        DAYLIGHT_OFFSET_SEC,
        NTP_SERVER_1,
        NTP_SERVER_2,
        NTP_SERVER_3
      );

      ntpConfigured = true;
      Serial.println("[NTP] Dang dong bo thoi gian thuc (UTC+7)...");
    }

    if (!ntpSyncedPrinted && isTimeSynced()) {
      char timeBuf[32];
      formatDateTime(time(nullptr), timeBuf, sizeof(timeBuf));

      Serial.printf(
        "[NTP] Dong bo thanh cong! Thoi gian hien tai: %s\n",
        timeBuf
      );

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

    // Mat Wi-Fi: danh dau trang thai gui telemetry that bai
    lastTelemetryBatchOk.store(false);

    // Thu ket noi lai Wi-Fi theo chu ky
    if (millis() - lastWiFiCheck >= 15000) {
      lastWiFiCheck = millis();

      Serial.println(
        "[Wi-Fi] Mat ket noi mang! Dang thu ket noi lai..."
      );

      WiFi.reconnect();
    }
  }

  // Kiem tra canh bao Telegram
  if (millis() - lastAlertCheckTime >= READ_INTERVAL) {
    lastAlertCheckTime = millis();
    checkTelegramAlerts();
  }

  // Giam sat bo nho
  if (millis() - lastMemoryPrintTime >= 10000) {
    lastMemoryPrintTime = millis();
    printSystemMemory();
  }

  vTaskDelay(pdMS_TO_TICKS(5));
}
