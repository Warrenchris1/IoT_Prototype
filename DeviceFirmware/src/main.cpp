/*============================================================================
  SENG3030 - Project Prototype - Device Firmware

  TEAM
    Asim Kara                - akara4314
    Warren Christopher Bwogi - wbwogi0568

  WHAT THIS PROGRAM DOES
    This firmware turns an M5Stick-C into a fully networked IoT node for our project prototype. The same firmware runs on BOTH team devices; only the
    credentials differ.

      * DATA COLLECTION - every sensor (ENV II SHT30 + QMP6988, IMU, battery) is read and published to the course MQTT broker on a one-second interval.
        The microphone is NOT included (it is handled manually, below). A single click of the power button toggles all data sending on and off; the
        screen background is GREEN while sending and BLUE while not sending.

      * MICROPHONE - the built-in microphone is recorded continuously into a ring buffer that always holds the most recent audio clip. Pressing the
        front button (button A, the one with the "M5" on it) publishes the latest clip: first a text message on <user>/mic/meta in the format
        "numbytes: nnnn", then the raw clip bytes on <user>/mic/bytes.
        The clip is binary (it contains 0x00 bytes), so it is streamed with beginPublish()/write()/endPublish() instead of a C-string publish.

      * CONTROL PANEL SUPPORT - the device starts with NO data subscriptions.
        It subscribes to exactly four control topics:
            SENG3030/Wednesday/<me>/<teammate>/subscribe|unsubscribe
            SENG3030/Wednesday/<teammate>/<me>/subscribe|unsubscribe
        A message on a .../subscribe topic carries a topic filter (for example SENG3030/Wednesday/wbwogi0568/mic/#); the device subscribes to it.
        A message on .../unsubscribe removes it. Nothing is hardcoded: the device displays and plays whatever it is told to subscribe to.
        Commands are accepted only from ourselves and our teammate

      * DEVICE GUI - a pleasant, high-contrast GUI drawn with the built-in TrueType fonts. When a new message arrives on a subscribed topic the
        device automatically switches to show that topic; further messages on the same topic update it automatically. Shaking the device releases
        the display (with a confirmation beep) so the next received message takes over.

      * SPEAKER PLAYBACK - shaking the device beeps to show it is ready for a new message. Any message received on a .../mic/bytes topic is played
        through the built-in speaker (a 2-deep queue absorbs bursts).

   TOPICS USED (all below SENG3030/Wednesday/<user>/)
      sensors/sht30/temperature, sensors/sht30/humidity
      sensors/qmp/temperature, sensors/qmp/pressure, sensors/qmp/altitude
      sensors/imu/accel, sensors/imu/gyro, sensors/battery
      mic/meta            payload "numbytes: nnnn"
      mic/bytes           payload = raw unsigned 8-bit PCM, 44100 Hz, mono
      hello               presence announcement on connect
      <ctrl>/<me>/subscribe|unsubscribe   control channel (received)

  TIMING
    No delay() calls anywhere (except microsecond-scale waits around the I2S peripheral switches). A millis()-based scheduler runs the 1 Hz sensor
    task; WiFi/MQTT reconnect logic is a non-blocking state machine.
============================================================================*/

#define MQTT_MAX_PACKET_SIZE 26000

#include <M5Unified.h>
#include <M5UnitENV.h>

#include <WiFi.h>
#include <WiFiClientSecure.h>
#include <PubSubClient.h>
#include <string.h>
#include <math.h>

// I2C Pins for the external I2C port
#define EXT_SDA 32
#define EXT_SCL 33

// WiFi / MQTT configuration
const char *ssid = "Warren";
const char *password = "Bwogi2002";

std::string mqtt_username = "wbwogi0568";
std::string mqtt_password = "0568";

const char *mqtt_teammate = "akara4314"; // partner's username (control whitelist)

const char *mqtt_day = "Wednesday"; // course section day

const char *mqtt_broker = "p07da41d.ala.us-east-1.emqxsl.com";
const int mqtt_port = 8883;

/*----------------------------------------------------------------------------
  MQTT topics
  We may only PUBLISH below our own base topic
  (SENG3030/Wednesday/<user>/). We may subscribe to anything below
  SENG3030/.
----------------------------------------------------------------------------*/
const std::string mqtt_base = std::string("SENG3030/") + mqtt_day + "/" + mqtt_username + "/";

// Sensor topics (published once per second - the "Data Collection" part)
const std::string top_sht_temp = mqtt_base + "sensors/sht30/temperature";
const std::string top_sht_hum = mqtt_base + "sensors/sht30/humidity";
const std::string top_qmp_temp = mqtt_base + "sensors/qmp/temperature";
const std::string top_qmp_pres = mqtt_base + "sensors/qmp/pressure";
const std::string top_qmp_alt = mqtt_base + "sensors/qmp/altitude";
const std::string top_imu_acc = mqtt_base + "sensors/imu/accel";
const std::string top_imu_gyr = mqtt_base + "sensors/imu/gyro";
const std::string top_batt = mqtt_base + "sensors/battery";

// Microphone topics (manual, on button press)
const std::string top_mic_meta = mqtt_base + "mic/meta";
const std::string top_mic_bytes = mqtt_base + "mic/bytes";

// Control channel - we accept commands from OURSELVES (this is our answer to "which user's control messages to listen to").
// Four explicit topics, nothing wildcarded:
//   SENG3030/Wednesday/<controller>/<me>/subscribe
//   SENG3030/Wednesday/<controller>/<me>/unsubscribe
// The payload of a control message is the topic filter to (un)subscribe.
const String ctrl_sub_self = String("SENG3030/") + mqtt_day + "/" + mqtt_username.c_str() + "/" + mqtt_username.c_str() + "/subscribe";
const String ctrl_unsub_self = String("SENG3030/") + mqtt_day + "/" + mqtt_username.c_str() + "/" + mqtt_username.c_str() + "/unsubscribe";
const String ctrl_sub_team = String("SENG3030/") + mqtt_day + "/" + mqtt_teammate + "/" + mqtt_username.c_str() + "/subscribe";
const String ctrl_unsub_team = String("SENG3030/") + mqtt_day + "/" + mqtt_teammate + "/" + mqtt_username.c_str() + "/unsubscribe";

/*----------------------------------------------------------------------------
  Recording buffer configuration
  A 240-sample chunk is requested from the microphone over and over; the chunks form a ring buffer that always holds the most recent clip
  (24000 samples = about 0.54 s at 44.1 kHz). This is the "latest audio clip" that is sent when button A is pressed.
----------------------------------------------------------------------------*/
static constexpr const size_t record_number = 100;                         // chunks in the ring
static constexpr const size_t record_length = 240;                         // samples per chunk
static constexpr const size_t record_size = record_number * record_length; // 24000
static constexpr const uint32_t record_samplerate = 44100;                 // Hz

static uint8_t *rec_data = nullptr;     // ring buffer (allocated in setup())
static size_t rec_idx = 0;              // ring slot of the NEXT chunk to record
static bool mic_capture_active = false; // true while a chunk is being recorded

/*----------------------------------------------------------------------------
  Received-audio playback queue
  Two 24000-byte buffers, so a clip that arrives while another is playing is queued instead of dropped. Filled by the MQTT callback, drained by the
  audio state machine in the main loop.
----------------------------------------------------------------------------*/
static constexpr uint8_t AUDIO_QUEUE = 2;
static uint8_t *audio_bufs[AUDIO_QUEUE] = {nullptr, nullptr};
static uint16_t audio_lens[AUDIO_QUEUE] = {0, 0};
static volatile uint8_t audio_q_head = 0; // next free slot
static volatile uint8_t audio_q_tail = 0; // next slot to play

/*----------------------------------------------------------------------------
  Speaker state machine
----------------------------------------------------------------------------*/
enum SpkState
{
    SPK_IDLE,
    SPK_PLAYING
};
static SpkState spk_state = SPK_IDLE;

/*----------------------------------------------------------------------------
  Subscription list
  The device starts with an EMPTY list; entries are added and removed by the Control Panel over MQTT. Nothing is hardcoded.
----------------------------------------------------------------------------*/
static constexpr uint8_t MAX_FILTERS = 8;
struct Filter
{
    char topic[80];
};
static Filter filters[MAX_FILTERS];
static uint8_t filter_count = 0;

/*----------------------------------------------------------------------------
  Data collection state
----------------------------------------------------------------------------*/
static bool sending = true;                      // true while sensor data is published
static constexpr uint32_t PERIOD_SENSORS = 1000; // all sensors every 1 s

/*----------------------------------------------------------------------------
  Display state
----------------------------------------------------------------------------*/
static constexpr uint8_t MAX_TOPIC_SLOTS = 16;
struct TopicSlot
{
    String topic;
    char payload[96];
};
static TopicSlot slots[MAX_TOPIC_SLOTS];
static uint8_t slot_count = 0;
static int8_t shown_slot = -1;    // index of the displayed topic, -1 = none
static uint32_t msg_total = 0;    // total data messages received
static bool ready_banner = false; // "READY" banner while waiting

/*----------------------------------------------------------------------------
  Shake detection (IMU)
----------------------------------------------------------------------------*/
static constexpr float SHAKE_THRESHOLD = 1.4f;      // |accel magnitude - 1g| in g
static constexpr uint8_t SHAKE_STREAK_NEEDED = 2;   // consecutive samples over threshold
static constexpr uint32_t SHAKE_SAMPLE_PERIOD = 25; // sample every 25 ms
static constexpr uint32_t SHAKE_COOLDOWN = 1000;    // 1 s between shakes
static uint8_t shake_streak = 0;
static uint32_t next_shake_sample = 0;
static uint32_t last_shake = 0;

/*----------------------------------------------------------------------------
  Scheduler / network state machine timestamps
----------------------------------------------------------------------------*/
static uint32_t next_sensors = 0;
static uint32_t next_screen = 0;
static uint32_t next_wifi_retry = 0;
static uint32_t next_mqtt_retry = 0;

static bool redraw_now = true; // force a full redraw

/*----------------------------------------------------------------------------
  Sensors
----------------------------------------------------------------------------*/
SHT3X sht3x; // SHT30 temperature + humidity
QMP6988 qmp; // QMP6988 temperature + pressure + altitude
bool env_ok = false;

/*----------------------------------------------------------------------------
  MQTT client
----------------------------------------------------------------------------*/
WiFiClientSecure espClient; // TLS-capable network client
PubSubClient client(espClient);

// TLS root certificate for the EMQX broker
const char *ca_cert = R"EOF(
-----BEGIN CERTIFICATE-----
MIIDrzCCApegAwIBAgIQCDvgVpBCRrGhdWrJWZHHSjANBgkqhkiG9w0BAQUFADBh
MQswCQYDVQQGEwJVUzEVMBMGA1UEChMMRGlnaUNlcnQgSW5jMRkwFwYDVQQLExB3
d3cuZGlnaWNlcnQuY29tMSAwHgYDVQQDExdEaWdpQ2VydCBHbG9iYWwgUm9vdCBD
QTAeFw0wNjExMTAwMDAwMDBaFw0zMTExMTAwMDAwMDBaMGExCzAJBgNVBAYTAlVT
MRUwEwYDVQQKEwxEaWdpQ2VydCBJbmMxGTAXBgNVBAsTEHd3dy5kaWdpY2VydC5j
b20xIDAeBgNVBAMTF0RpZ2lDZXJ0IEdsb2JhbCBSb290IENBMIIBIjANBgkqhkiG
9w0BAQEFAAOCAQ8AMIIBCgKCAQEA4jvhEXLeqKTTo1eqUKKPC3eQyaKl7hLOllsB
CSDMAZOnTjC3U/dDxGkAV53ijSLdhwZAAIEJzs4bg7/fzTtxRuLWZscFs3YnFo97
nh6Vfe63SKMI2tavegw5BmV/Sl0fvBf4q77uKNd0f3p4mVmFaG5cIzJLv07A6Fpt
43C/dxC//AH2hdmoRBBYMql1GNXRor5H4idq9Joz+EkIYIvUX7Q6hL+hqkpMfT7P
T19sdl6gSzeRntwi5m3OFBqOasv+zbMUZBfHWymeMr/y7vrTC0LUq7dBMtoM1O/4
gdW7jVg/tRvoSSiicNoxBN33shbyTApOB6jtSj1etX+jkMOvJwIDAQABo2MwYTAO
BgNVHQ8BAf8EBAMCAYYwDwYDVR0TAQH/BAUwAwEB/zAdBgNVHQ4EFgQUA95QNVbR
TLtm8KPiGxvDl7I90VUwHwYDVR0jBBgwFoAUA95QNVbRTLtm8KPiGxvDl7I90VUw
DQYJKoZIhvcNAQEFBQADggEBAMucN6pIExIK+t1EnE9SsPTfrgT1eXkIoyQY/Esr
hMAtudXH/vTBH1jLuG2cenTnmCmrEbXjcKChzUyImZOMkXDiqw8cvpOp/2PV5Adg
06O/nVsJ8dWO41P0jmP6P6fbtGbfYmbW0W5BjfIttep3Sp+dWOIrWcBAI+0tKIJF
PnlUkiaY4IBIqDfv8NZ5YBberOgOzW6sRBc4L0na4UU+Krk2U886UAb3LujEV0ls
YSEY1QSteDwsOoBrp+uvFRTp2InBuThs4pFsiv9kuXclVzDAGySj4dzp30d8tbQk
CAUw7C29C79Fv1C5qfPrmAESrciIxpg0X40KPMbp1ZWVbd4=
-----END CERTIFICATE-----
)EOF";

/*----------------------------------------------------------------------------
  Function prototypes
----------------------------------------------------------------------------*/
void ensure_wifi(void);
void ensure_mqtt(void);
void resubscribe_all(void);
void mqttCallback(char *topic, byte *payload, unsigned int length);
void sensor_task(void);
void mic_record(void);
void send_mic_clip(void);
void audio_service(void);
void shake_detect(void);
void trigger_shake(void);
void beep_ready(void);
void apply_subscribe(const String &filter);
void apply_unsubscribe(const String &filter);
bool topic_matches(const char *filter, const String &topic);
int8_t find_slot(const String &t);
void draw_screen(void);
String shorten_topic(const String &t);
const char *unit_for(const String &t);

/*============================================================================
  setup
============================================================================*/
void setup(void)
{
    auto cfg = M5.config();
    M5.begin(cfg);

    M5.Display.setRotation(1); // landscape 160 x 80
    M5.Display.setTextColor(TFT_WHITE);
    M5.Display.setTextDatum(top_left);

    Serial.begin(115200);
    Serial.println("** SENG3030 Project - Device Firmware **");

    // --- ENV II unit (SHT30 + QMP6988) on the Grove I2C port ---------------
    if (!qmp.begin(&Wire, QMP6988_SLAVE_ADDRESS_L, EXT_SDA, EXT_SCL, 400000U))
    {
        Serial.println("WARNING: could not find QMP6988");
    }
    if (!sht3x.begin(&Wire, SHT3X_I2C_ADDR, EXT_SDA, EXT_SCL, 400000U))
    {
        Serial.println("WARNING: could not find SHT3X");
    }
    env_ok = true; // publish anyway; the read is simply skipped if absent

    // --- Audio buffers -----------------------------------------------------
    // 8-bit audio keeps the buffers small; the ESP32-Pico only has 320 KB of
    // RAM and the TLS handshake needs a large chunk of it.
    rec_data = (uint8_t *)heap_caps_malloc(record_size, MALLOC_CAP_8BIT);
    memset(rec_data, 128, record_size); // 128 = centre = silence (8-bit)

    for (uint8_t i = 0; i < AUDIO_QUEUE; ++i)
    {
        audio_bufs[i] = (uint8_t *)heap_caps_malloc(record_size, MALLOC_CAP_8BIT);
        memset(audio_bufs[i], 128, record_size);
    }

    // --- Microphone / speaker ----------------------------------------------
    // They share the one I2S peripheral: start with the mic running, the
    // speaker off (the state machine swaps them for playback / beeps).
    M5.Speaker.setVolume(255);
    M5.Speaker.end();
    M5.Mic.begin();
    Serial.printf("Mic enabled: %d\n", (int)M5.Mic.isEnabled());

    // --- Network -----------------------------------------------------------
    WiFi.mode(WIFI_STA);
    WiFi.begin(ssid, password);

    espClient.setCACert(ca_cert);

    client.setServer(mqtt_broker, mqtt_port);
    client.setKeepAlive(60);
    client.setCallback(mqttCallback);

    draw_screen();
    Serial.printf("Free heap: %lu bytes\n", (unsigned long)ESP.getFreeHeap());
}

/*============================================================================
  loop - the non-blocking scheduler
============================================================================*/
void loop(void)
{
    uint32_t now = millis();

    M5.update();   // refresh button states (incl. the power button)
    ensure_wifi(); // non-blocking WiFi state machine
    ensure_mqtt(); // non-blocking MQTT (re)connect + resubscribe

    // Service MQTT whenever connected (this also drives the keep-alive)
    if (client.connected())
    {
        client.loop(); // triggers mqttCallback() for incoming messages
    }

    // --- Power button: single click toggles data sending -------------------
    if (M5.BtnPWR.wasClicked())
    {
        sending = !sending;
        Serial.printf("Data sending %s\n", sending ? "ON" : "OFF");
        draw_screen();
    }

    // --- Front button (A, the "M5" button): publish the latest audio clip --
    if (M5.BtnA.wasClicked())
    {
        send_mic_clip();
    }

    // --- Sensor task: all sensors (except the microphone) every 1 second --
    // Skipped while the broker is unreachable so publishes do not pile up.
    if (sending && client.connected())
    {
        if (now >= next_sensors)
        {
            sensor_task();
            next_sensors = now + PERIOD_SENSORS;
        }
    }
    else
    {
        next_sensors = now + PERIOD_SENSORS; // keep the schedule anchored
    }

    // --- Continuous microphone capture (paused during playback) ------------
    mic_record();

    // --- Received-audio playback state machine ------------------------------
    audio_service();

    // --- Shake detection -----------------------------------------------------
    shake_detect();

    // --- Screen refresh (1 Hz, or immediately on events) --------------------
    if (redraw_now || now >= next_screen)
    {
        draw_screen();
        redraw_now = false;
        next_screen = now + 1000;
    }
}

/*============================================================================
  Non-blocking WiFi state machine
============================================================================*/
void ensure_wifi(void)
{
    if (WiFi.status() == WL_CONNECTED)
    {
        return;
    }

    uint32_t now = millis();
    if (now < next_wifi_retry)
    {
        return;
    }
    next_wifi_retry = now + 10000;

    Serial.println("WiFi lost - reconnecting...");
    WiFi.disconnect();
    WiFi.begin(ssid, password);
}

/*============================================================================
  Non-blocking MQTT state machine
============================================================================*/
void ensure_mqtt(void)
{
    if (WiFi.status() != WL_CONNECTED || client.connected())
    {
        return;
    }

    uint32_t now = millis();
    if (now < next_mqtt_retry)
    {
        return;
    }
    next_mqtt_retry = now + 5000;

    String client_id = "proj-" + String(WiFi.macAddress());
    Serial.printf("Connecting to MQTT broker as %s ...\n", client_id.c_str());

    // NOTE: the TLS handshake inside connect() blocks for a few seconds. This
    // is a single network operation that must complete before messages flow.
    if (client.connect(client_id.c_str(), mqtt_username.c_str(), mqtt_password.c_str()))
    {
        Serial.println("Connected to MQTT broker");
        resubscribe_all();
    }
    else
    {
        Serial.printf("MQTT connect failed, rc=%d\n", client.state());
    }
}

/*----------------------------------------------------------------------------
  resubscribe_all - (re)subscribe the control channel and every filter PubSubClient does not remember subscriptions across reconnects, so this is
  called after EVERY successful connect.
----------------------------------------------------------------------------*/
void resubscribe_all(void)
{
    client.subscribe(ctrl_sub_self.c_str());
    client.subscribe(ctrl_unsub_self.c_str());
    client.subscribe(ctrl_sub_team.c_str());
    client.subscribe(ctrl_unsub_team.c_str());

    for (uint8_t i = 0; i < filter_count; ++i)
    {
        client.subscribe(filters[i].topic);
        Serial.printf("Resubscribed: %s\n", filters[i].topic);
    }

    client.publish((mqtt_base + "hello").c_str(), "SENG3030 project device online");
}

/*============================================================================
  mqttCallback - one incoming MQTT message
============================================================================*/
void mqttCallback(char *topic, byte *payload, unsigned int length)
{
    String t(topic);

    // --- Control channel ----------------------------------------------------
    // Four explicit topics; commands are accepted only from ourselves and our teammate.
    bool is_control = false;
    bool is_subscribe = false;
    if (t == ctrl_sub_self || t == ctrl_sub_team)
    {
        is_control = true;
        is_subscribe = true;
    }
    else if (t == ctrl_unsub_self || t == ctrl_unsub_team)
    {
        is_control = true;
        is_subscribe = false;
    }

    if (is_control)
    {
        String filter;
        filter.reserve(length);
        for (unsigned int i = 0; i < length; ++i)
        {
            filter += (char)payload[i];
        }
        if (is_subscribe)
        {
            apply_subscribe(filter);
        }
        else
        {
            apply_unsubscribe(filter);
        }
        return;
    }

    // --- Data message (only subscribed topics are delivered by the broker) --
    msg_total++;

    // Audio clips are queued for playback regardless of the display lock.
    if (t.endsWith("/mic/bytes"))
    {
        // queue for playback (drop only if the 2-deep queue is full)
        uint8_t next = (audio_q_head + 1) % AUDIO_QUEUE;
        if (next != audio_q_tail)
        {
            uint16_t n = (length > record_size) ? (uint16_t)record_size : (uint16_t)length;
            memcpy(audio_bufs[audio_q_head], payload, n);
            audio_lens[audio_q_head] = n;
            audio_q_head = next;
            Serial.printf("Queued audio: %u bytes from %s\n", (unsigned)n, t.c_str());
        }
        else
        {
            Serial.println("Audio queue full - clip dropped");
        }
    }

    // --- Display lock --------------------------------------------------------
    // First message (or first after a shake) locks the display onto its topic; further messages on that same topic just update it. Messages on other
    // topics are ignored until the device is shaken.
    int8_t idx = find_slot(t);
    if (idx < 0)
    {
        if (slot_count < MAX_TOPIC_SLOTS)
        {
            idx = slot_count;
            slots[idx].topic = t;
            slot_count++;
        }
        else
        {
            return; // rotation list full - audio was already queued above
        }
    }

    if (t.endsWith("/mic/bytes"))
    {
        snprintf(slots[idx].payload, sizeof(slots[idx].payload),
                 "AUDIO CLIP - %u bytes", (unsigned)length);
    }
    else
    {
        // Text payload (with unit annotation for readability)
        char buf[80];
        unsigned int n = (length < sizeof(buf) - 1) ? length : (sizeof(buf) - 1);
        memcpy(buf, payload, n);
        buf[n] = 0;
        snprintf(slots[idx].payload, sizeof(slots[idx].payload), "%s%s", buf, unit_for(t));
    }

    if (shown_slot < 0)
    {
        shown_slot = idx;
        ready_banner = false;
        Serial.printf("Display locked on: %s\n", t.c_str());
    }

    if (shown_slot == idx)
    {
        redraw_now = true;
    }
}

/*============================================================================
  Control channel handlers
============================================================================*/

/*----------------------------------------------------------------------------
  apply_subscribe - subscribe to a filter sent by the Control Panel
  The payload must be a topic filter below SENG3030/. Duplicate filters are harmless but are only stored once.
----------------------------------------------------------------------------*/
void apply_subscribe(const String &filter)
{
    if (!filter.startsWith("SENG3030/"))
    {
        Serial.printf("Rejected subscribe (not under SENG3030/): %s\n", filter.c_str());
        return;
    }
    if (filter.length() >= sizeof(filters[0].topic))
    {
        Serial.printf("Rejected subscribe (filter too long): %s\n", filter.c_str());
        return;
    }

    for (uint8_t i = 0; i < filter_count; ++i)
    {
        if (filter == filters[i].topic)
        {
            client.subscribe(filters[i].topic); // re-affirm, harmless
            Serial.printf("Already subscribed: %s\n", filter.c_str());
            return;
        }
    }

    if (filter_count >= MAX_FILTERS)
    {
        Serial.printf("Rejected subscribe (list full): %s\n", filter.c_str());
        return;
    }

    strncpy(filters[filter_count].topic, filter.c_str(), sizeof(filters[0].topic) - 1);
    filters[filter_count].topic[sizeof(filters[0].topic) - 1] = 0;
    filter_count++;

    client.subscribe(filter.c_str());
    Serial.printf("Subscribed: %s\n", filter.c_str());
    redraw_now = true;
}

/*----------------------------------------------------------------------------
  apply_unsubscribe - remove a filter sent by the Control Panel
  If the topic currently shown on screen matches the removed filter, the display is released.
----------------------------------------------------------------------------*/
void apply_unsubscribe(const String &filter)
{
    client.unsubscribe(filter.c_str());

    for (uint8_t i = 0; i < filter_count; ++i)
    {
        if (filter == filters[i].topic)
        {
            for (uint8_t j = i; j < filter_count - 1; ++j)
            {
                filters[j] = filters[j + 1];
            }
            filter_count--;
            Serial.printf("Unsubscribed: %s\n", filter.c_str());
            break;
        }
    }

    for (uint8_t i = 0; i < slot_count;)
    {
        if (topic_matches(filter.c_str(), slots[i].topic))
        {
            if (shown_slot == (int8_t)i)
            {
                shown_slot = -1;
            }
            else if (shown_slot > (int8_t)i)
            {
                shown_slot--;
            }
            for (uint8_t j = i; j < slot_count - 1; ++j)
            {
                slots[j] = slots[j + 1];
            }
            slot_count--;
        }
        else
        {
            i++;
        }
    }
    if (slot_count == 0)
    {
        shown_slot = -1;
        Serial.println("Display released (its topic was unsubscribed)");
    }
    redraw_now = true;
}

/*----------------------------------------------------------------------------
  find_slot - index of the stored topic, or -1 if it has not been seen yet
----------------------------------------------------------------------------*/
int8_t find_slot(const String &t)
{
    for (uint8_t i = 0; i < slot_count; ++i)
    {
        if (slots[i].topic == t)
        {
            return i;
        }
    }
    return -1;
}

/*----------------------------------------------------------------------------
  topic_matches - MQTT wildcard match of a topic against a filter
----------------------------------------------------------------------------*/
bool topic_matches(const char *filter, const String &topic)
{
    String f(filter);
    String t(topic);
    uint16_t fi = 0, ti = 0;

    while (fi < f.length())
    {
        char fc = f[fi];
        if (fc == '#')
        {
            // '#' must be the last character of the filter
            return true;
        }
        if (fc == '+')
        {
            // skip one topic level in the subject
            if (ti >= t.length())
            {
                return false;
            }
            while (ti < t.length() && t[ti] != '/')
            {
                ti++;
            }
            fi++;
            continue;
        }
        if (ti >= t.length() || t[ti] != fc)
        {
            return false;
        }
        ti++;
        fi++;
    }
    return ti == t.length();
}

/*============================================================================
  Sensor task - read every sensor (except the microphone) and publish it. Runs once per second (PERIOD_SENSORS).
============================================================================*/
void sensor_task(void)
{
    if (env_ok)
    {
        if (sht3x.update())
        {
            client.publish(top_sht_temp.c_str(), String(sht3x.cTemp, 1).c_str());
            client.publish(top_sht_hum.c_str(), String(sht3x.humidity, 1).c_str());
        }
        if (qmp.update())
        {
            client.publish(top_qmp_temp.c_str(), String(qmp.cTemp, 1).c_str());
            client.publish(top_qmp_pres.c_str(), String((int32_t)qmp.pressure).c_str());
            client.publish(top_qmp_alt.c_str(), String(qmp.altitude, 1).c_str());
        }
    }

    if (M5.Imu.update())
    {
        auto d = M5.Imu.getImuData();
        String acc = String(d.accel.x, 2) + "," + String(d.accel.y, 2) + "," + String(d.accel.z, 2);
        String gyr = String(d.gyro.x, 2) + "," + String(d.gyro.y, 2) + "," + String(d.gyro.z, 2);
        client.publish(top_imu_acc.c_str(), acc.c_str());
        client.publish(top_imu_gyr.c_str(), gyr.c_str());
    }

    int32_t mv = M5.Power.getBatteryVoltage();
    client.publish(top_batt.c_str(), String(mv).c_str());
}

/*============================================================================
  Microphone - continuous non-blocking capture into the ring buffer
============================================================================*/
void mic_record(void)
{
    if (!M5.Mic.isEnabled())
    {
        return; // speaker is active (playback in progress)
    }

    if (!mic_capture_active)
    {
        // Request the next chunk; record() returns true when the request is accepted and the hardware fills the buffer in the background.
        if (M5.Mic.record(&rec_data[rec_idx * record_length], record_length, record_samplerate))
        {
            mic_capture_active = true;
            if (++rec_idx >= record_number)
            {
                rec_idx = 0;
            }
        }
        else
        {
            // Diagnostics: if this logs repeatedly, the microphone could not
            // start and every published clip will be silence.
            static uint32_t rec_fail_count = 0;
            if ((++rec_fail_count % 100) == 1)
            {
                Serial.printf("Mic.record() FAILED (%lu times)\n",
                              (unsigned long)rec_fail_count);
            }
        }
        return;
    }

    // The chunk is ready once isRecording() goes false
    if (M5.Mic.isRecording())
    {
        return;
    }
    mic_capture_active = false;
}

/*============================================================================
  send_mic_clip - publish the latest audio clip (button A)
  Order: mic/meta first ("numbytes: nnnn"), then mic/bytes as raw binary.
  The ring is sent in CHRONOLOGICAL order: from the oldest chunk (the next one to be overwritten) to the end, then from the start of the ring.
----------------------------------------------------------------------------*/
void send_mic_clip(void)
{
    if (!client.connected())
    {
        Serial.println("Cannot send clip - not connected to the broker");
        return;
    }

    // Wait for the in-flight capture to finish so the ring is stable while
    // it is being sent. Recording is paused during the send.
    while (M5.Mic.isRecording())
    {
        delay(1);
    }

    // 1) Metadata message, format "numbytes: nnnn"
    String meta = "numbytes: " + String((unsigned)record_size);
    if (!client.publish(top_mic_meta.c_str(), meta.c_str()))
    {
        Serial.println("mic/meta publish failed");
        return;
    }

    // 2) Raw audio bytes. Binary payloads contain 0x00 bytes, so a C-string publish would truncate them: stream with beginPublish/write/
    //    endPublish (no copy is made).
    size_t tail = (record_number - rec_idx) * record_length; // oldest chunk -> end
    size_t head = record_size - tail;                        // start -> oldest chunk

    if (client.beginPublish(top_mic_bytes.c_str(), record_size, false))
    {
        client.write(&rec_data[rec_idx * record_length], tail);
        client.write(rec_data, head);
        client.endPublish();
        Serial.printf("Published mic clip: %u bytes (%u + %u)\n",
                      (unsigned)record_size, (unsigned)tail, (unsigned)head);
    }
    else
    {
        Serial.println("mic/bytes publish failed (connection lost or message too large)");
    }
}

/*============================================================================
  audio_service - play queued clips through the speaker
  Swaps the shared I2S peripheral between microphone and speaker as needed.
============================================================================*/
void audio_service(void)
{
    switch (spk_state)
    {
    case SPK_IDLE:
        if (audio_q_tail == audio_q_head)
        {
            return; // nothing queued
        }
        {
            uint8_t *buf = audio_bufs[audio_q_tail];
            uint16_t len = audio_lens[audio_q_tail];
            audio_q_tail = (audio_q_tail + 1) % AUDIO_QUEUE;

            // Wait for the in-flight capture, then switch peripherals.
            while (M5.Mic.isRecording())
            {
                delay(1);
            }
            M5.Mic.end();
            M5.Speaker.begin();

            // playRaw(data, len, rate, stereo, repeat) - channel is chosen automatically. Unsigned 8-bit data is centred on 128 by the library(produced by mic).
            M5.Speaker.playRaw(buf, len, record_samplerate, false, 1);
            spk_state = SPK_PLAYING;
            Serial.printf("Playing %u bytes of audio\n", (unsigned)len);
            redraw_now = true;
        }
        break;

    case SPK_PLAYING:
        if (!M5.Speaker.isPlaying())
        {
            // Playback finished: back to recording.
            M5.Speaker.end();
            M5.Mic.begin();
            spk_state = SPK_IDLE;
            Serial.println("Playback finished - back to recording");
            redraw_now = true;
        }
        break;
    }
}

/*============================================================================
  Shake detection - IMU accelerometer magnitude
============================================================================*/
void shake_detect(void)
{
    uint32_t now = millis();
    if (now < next_shake_sample)
    {
        return;
    }
    next_shake_sample = now + SHAKE_SAMPLE_PERIOD;

    if (!M5.Imu.update())
    {
        return;
    }

    auto d = M5.Imu.getImuData();
    float mag = sqrtf(d.accel.x * d.accel.x +
                      d.accel.y * d.accel.y +
                      d.accel.z * d.accel.z);
    float dev = fabsf(mag - 1.0f); // distance from 1 g

    if (dev > SHAKE_THRESHOLD)
    {
        if (++shake_streak >= SHAKE_STREAK_NEEDED)
        {
            trigger_shake();
        }
    }
    else
    {
        shake_streak = 0;
    }
}

/*----------------------------------------------------------------------------
  trigger_shake - release the displayed topic and beep
----------------------------------------------------------------------------*/
void trigger_shake(void)
{
    uint32_t now = millis();
    shake_streak = 0;

    if (now - last_shake < SHAKE_COOLDOWN)
    {
        return; // ignore shakes in quick succession
    }
    last_shake = now;

    if (slot_count > 1)
    {
        shown_slot = (shown_slot + 1) % slot_count;
        ready_banner = false;
        Serial.printf("SHAKE - now showing: %s\n", slots[shown_slot].topic.c_str());
    }
    else
    {
        // Only one (or no) topic known: release the display and wait for
        // the next message.
        shown_slot = -1;
        ready_banner = true;
        Serial.println("SHAKE - display released, ready for the next message");
    }
    redraw_now = true;

    // Beep to confirm readiness. Skipped while audio is already playing
    if (spk_state == SPK_IDLE)
    {
        beep_ready();
    }
}

/*----------------------------------------------------------------------------
  beep_ready - two short beeps (mic <-> speaker peripheral swap)
  We wait for isPlaying() to drop before the next beep and before switching back to the microphone.
----------------------------------------------------------------------------*/
void beep_ready(void)
{
    while (M5.Mic.isRecording())
    {
        delay(1);
    }
    M5.Mic.end();
    M5.Speaker.begin();

    M5.Speaker.tone(1760, 70);
    while (M5.Speaker.isPlaying())
    {
        delay(1);
    }
    delay(40);
    M5.Speaker.tone(1760, 70);
    while (M5.Speaker.isPlaying())
    {
        delay(1);
    }

    M5.Speaker.end();
    M5.Mic.begin();
}

/*============================================================================
  Display
============================================================================*/

/*----------------------------------------------------------------------------
  shorten_topic - strip the course prefix so more of the topic fits on screen
----------------------------------------------------------------------------*/
String shorten_topic(const String &t)
{
    String prefix = String("SENG3030/") + mqtt_day + "/";
    if (t.startsWith(prefix))
    {
        return t.substring(prefix.length());
    }
    return t;
}

/*----------------------------------------------------------------------------
  unit_for - small annotation for readability (display only, no logic)
----------------------------------------------------------------------------*/
const char *unit_for(const String &t)
{
    if (t.endsWith("/temperature"))
        return " C";
    if (t.endsWith("/humidity"))
        return " %rH";
    if (t.endsWith("/pressure"))
        return " Pa";
    if (t.endsWith("/altitude"))
        return " m";
    if (t.endsWith("/accel"))
        return " g";
    if (t.endsWith("/gyro"))
        return " dps";
    if (t.endsWith("/battery"))
        return " mV";
    return "";
}

/*----------------------------------------------------------------------------
  draw_wrapped - draw a string, wrapping at the screen width, return new y
----------------------------------------------------------------------------*/
static int16_t draw_wrapped(int16_t x, int16_t y, const String &s, uint8_t max_lines)
{
    int16_t line_h = M5.Display.fontHeight() + 2;
    String line = "";
    uint8_t lines = 0;

    for (uint16_t i = 0; i < s.length(); ++i)
    {
        String test = line + s[i];
        if (M5.Display.textWidth(test.c_str()) > (M5.Display.width() - 8) && line.length())
        {
            M5.Display.drawString(line, x, y);
            y += line_h;
            line = String(s[i]);
            if (++lines >= max_lines)
            {
                line = "...";
                break;
            }
            continue;
        }
        line = test;
    }

    if (line.length())
    {
        M5.Display.drawString(line, x, y);
        y += line_h;
    }
    return y;
}

/*----------------------------------------------------------------------------
  draw_screen - the whole GUI
  Background colour = data collection status:
    GREEN  = sending
    BLUE   = not sending
----------------------------------------------------------------------------*/
void draw_screen(void)
{
    uint16_t bg = sending ? TFT_GREEN : TFT_BLUE;

    M5.Display.fillScreen(bg);

    int16_t y = 0;

    // --- Header -------------------------------------------------------------
    M5.Display.setFont(&fonts::FreeSansBold9pt7b);
    M5.Display.setTextColor(sending ? TFT_YELLOW : TFT_CYAN, bg);
    M5.Display.drawString(sending ? "SEND ON" : "SEND OFF", 4, 2);
    y += M5.Display.fontHeight() + 2;

    // --- Topic (the subscribed topic currently displayed) --------------------
    if (shown_slot >= 0)
    {
        M5.Display.setTextColor(TFT_WHITE, bg);
        y = draw_wrapped(4, y, shorten_topic(slots[shown_slot].topic), 2);
        y += 1;
    }
    else if (ready_banner)
    {
        M5.Display.setFont(&fonts::FreeSansBold12pt7b);
        M5.Display.setTextColor(TFT_YELLOW, bg);
        M5.Display.drawString("READY", 4, y);
        y += M5.Display.fontHeight() + 3;
        M5.Display.setFont(&fonts::FreeSansBold9pt7b);
        M5.Display.setTextColor(TFT_WHITE, bg);
        M5.Display.drawString("awaiting next msg", 4, y);
        y += M5.Display.fontHeight() + 2;
    }

    // --- Value ----------------------------------------------------------------
    if (shown_slot >= 0)
    {
        M5.Display.setFont(&fonts::FreeSansBold12pt7b);
        M5.Display.setTextColor(sending ? TFT_YELLOW : TFT_WHITE, bg);
        y = draw_wrapped(4, y, slots[shown_slot].payload, 2);
        y += 2;
    }

    // --- Status footer ---------------------------------------------------------
    // Skipped when a long topic + long payload already fill the 80-px screen.
    if (y > M5.Display.height() - 14)
    {
        return;
    }

    M5.Display.setFont(&fonts::FreeSansBold9pt7b);
    if (shown_slot < 0 && !ready_banner)
    {
        // Idle screen: explain the current state
        M5.Display.setTextColor(TFT_WHITE, bg);
        M5.Display.drawString(filter_count == 0 ? "no subscriptions" : "subscribed - waiting...", 4, y);
        y += M5.Display.fontHeight() + 2;
        if (filter_count > 0)
        {
            M5.Display.setTextColor(TFT_CYAN, bg);
            for (uint8_t i = 0; i < filter_count && y < M5.Display.height() - 12; ++i)
            {
                y = draw_wrapped(4, y, String("+ ") + filters[i].topic, 1);
            }
        }
    }
    else
    {
        M5.Display.setTextColor(TFT_WHITE, bg);
        String foot = String("subs ") + filter_count + "  msgs " + msg_total;
        if (spk_state == SPK_PLAYING)
        {
            foot += "  PLAYING";
        }
        else if (ready_banner)
        {
            foot += "  READY";
        }
        M5.Display.drawString(foot, 4, y);
    }
}