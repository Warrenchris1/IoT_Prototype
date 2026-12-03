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
const char* ssid       = "Warren";  
const char* password   = "Bwogi2002";    

std::string mqtt_username = "wbwogi0568";   
std::string mqtt_password = "0568";    

const char* mqtt_teammate = "akara4314";         // partner's username (control whitelist)

const char* mqtt_day      = "Wednesday";         // course section day

const char* mqtt_broker  = "p07da41d.ala.us-east-1.emqxsl.com";
const int   mqtt_port    = 8883;

/*----------------------------------------------------------------------------
  MQTT topics
  We may only PUBLISH below our own base topic
  (SENG3030/Wednesday/<user>/). We may subscribe to anything below
  SENG3030/.
----------------------------------------------------------------------------*/
const std::string mqtt_base = std::string("SENG3030/") + mqtt_day + "/" + mqtt_username + "/";

// Sensor topics (published once per second - the "Data Collection" part)
const std::string top_sht_temp = mqtt_base + "sensors/sht30/temperature";
const std::string top_sht_hum  = mqtt_base + "sensors/sht30/humidity";
const std::string top_qmp_temp = mqtt_base + "sensors/qmp/temperature";
const std::string top_qmp_pres = mqtt_base + "sensors/qmp/pressure";
const std::string top_qmp_alt  = mqtt_base + "sensors/qmp/altitude";
const std::string top_imu_acc  = mqtt_base + "sensors/imu/accel";
const std::string top_imu_gyr  = mqtt_base + "sensors/imu/gyro";
const std::string top_batt     = mqtt_base + "sensors/battery";

// Microphone topics (manual, on button press)
const std::string top_mic_meta  = mqtt_base + "mic/meta";
const std::string top_mic_bytes = mqtt_base + "mic/bytes";

// Control channel - we accept commands from OURSELVES (this is our answer to "which user's control messages to listen to"). 
// Four explicit topics, nothing wildcarded:
//   SENG3030/Wednesday/<controller>/<me>/subscribe
//   SENG3030/Wednesday/<controller>/<me>/unsubscribe
// The payload of a control message is the topic filter to (un)subscribe.
const String ctrl_sub_self = String("SENG3030/") + mqtt_day + "/" + mqtt_username     + "/" + mqtt_username + "/subscribe";
const String ctrl_unsub_self = String("SENG3030/") + mqtt_day + "/" + mqtt_username   + "/" + mqtt_username + "/unsubscribe";
const String ctrl_sub_team = String("SENG3030/") + mqtt_day + "/" + mqtt_teammate + "/" + mqtt_username + "/subscribe";
const String ctrl_unsub_team = String("SENG3030/") + mqtt_day + "/" + mqtt_teammate + "/" + mqtt_username + "/unsubscribe";

/*----------------------------------------------------------------------------
  Recording buffer configuration
  A 240-sample chunk is requested from the microphone over and over; the chunks form a ring buffer that always holds the most recent clip
  (24000 samples = about 0.54 s at 44.1 kHz). This is the "latest audio clip" that is sent when button A is pressed.
----------------------------------------------------------------------------*/
static constexpr const size_t record_number     = 100;    // chunks in the ring
static constexpr const size_t record_length     = 240;    // samples per chunk
static constexpr const size_t record_size       = record_number * record_length;  // 24000
static constexpr const uint32_t record_samplerate = 44100; // Hz

static uint8_t* rec_data = nullptr;      // ring buffer (allocated in setup())
static size_t   rec_idx  = 0;            // ring slot of the NEXT chunk to record
static bool     mic_capture_active = false;  // true while a chunk is being recorded

/*----------------------------------------------------------------------------
  Received-audio playback queue
  Two 24000-byte buffers, so a clip that arrives while another is playing is queued instead of dropped. Filled by the MQTT callback, drained by the
  audio state machine in the main loop.
----------------------------------------------------------------------------*/
static constexpr uint8_t AUDIO_QUEUE = 2;
static uint8_t* audio_bufs[AUDIO_QUEUE] = {nullptr, nullptr};
static uint16_t audio_lens[AUDIO_QUEUE] = {0, 0};
static volatile uint8_t audio_q_head = 0;   // next free slot
static volatile uint8_t audio_q_tail = 0;   // next slot to play

/*----------------------------------------------------------------------------
  Speaker state machine
----------------------------------------------------------------------------*/
enum SpkState { SPK_IDLE, SPK_PLAYING };
static SpkState spk_state = SPK_IDLE;

/*----------------------------------------------------------------------------
  Subscription list 
  The device starts with an EMPTY list; entries are added and removed by the Control Panel over MQTT. Nothing is hardcoded.
----------------------------------------------------------------------------*/
static constexpr uint8_t MAX_FILTERS = 8;
struct Filter {
    char topic[80];
};
static Filter filters[MAX_FILTERS];
static uint8_t filter_count = 0;

/*----------------------------------------------------------------------------
  Data collection state
----------------------------------------------------------------------------*/
static bool sending = true;        // true while sensor data is published
static constexpr uint32_t PERIOD_SENSORS = 1000;   // all sensors every 1 s

/*----------------------------------------------------------------------------
  Display state
----------------------------------------------------------------------------*/
static String shown_topic = "";    // "" = no topic locked on the display
static char   shown_payload[96];   // text of the latest message on that topic
static uint32_t msg_total = 0;     // total data messages received
static bool   ready_banner = false;// "READY" banner after a shake

/*----------------------------------------------------------------------------
  Shake detection (IMU)
----------------------------------------------------------------------------*/
static constexpr float   SHAKE_THRESHOLD = 1.4f;  // |accel magnitude - 1g| in g
static constexpr uint8_t SHAKE_STREAK_NEEDED = 2; // consecutive samples over threshold
static constexpr uint32_t SHAKE_SAMPLE_PERIOD = 25; // sample every 25 ms
static constexpr uint32_t SHAKE_COOLDOWN = 1000;    // 1 s between shakes
static uint8_t  shake_streak = 0;
static uint32_t next_shake_sample = 0;
static uint32_t last_shake = 0;

/*----------------------------------------------------------------------------
  Scheduler / network state machine timestamps
----------------------------------------------------------------------------*/
static uint32_t next_sensors = 0;
static uint32_t next_screen  = 0;
static uint32_t next_wifi_retry = 0;
static uint32_t next_mqtt_retry = 0;

static bool redraw_now = true;      // force a full redraw

/*----------------------------------------------------------------------------
  Sensors
----------------------------------------------------------------------------*/
SHT3X   sht3x;        // SHT30 temperature + humidity
QMP6988 qmp;          // QMP6988 temperature + pressure + altitude
bool    env_ok = false;

/*----------------------------------------------------------------------------
  MQTT client
----------------------------------------------------------------------------*/
WiFiClientSecure espClient;   // TLS-capable network client
PubSubClient client(espClient);

// TLS root certificate for the EMQX broker
const char* ca_cert = R"EOF(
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

