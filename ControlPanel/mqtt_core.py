#============================================================================
# SENG3030 - Project Prototype - Control Panel MQTT Core
#
# TEAM
#   Asim Kara                - akara4314
#   Warren Christopher Bwogi - wbwogi0568
#
# WHAT THIS MODULE DOES
#   Provides the backend MQTT engine (ControlPanelCore) for the desktop
#   Control Panel application. It handles broker communication, live topic
#   discovery, and remote subscription management for our M5Stick-C nodes.
#
#   - BROKER CONNECTION - connects to the course EMQX broker over TLS using
#     credentials and paths loaded from config.json. Paho's background
#     network thread (loop_start) keeps network I/O completely decoupled
#     from the Tkinter GUI thread.
#
#   - LIVE TOPIC AGGREGATION - subscribes to SENG3030/# to passively capture
#     every active topic on the course hierarchy, tracking message counts,
#     last-seen timestamps, and human-readable payload previews (flagging
#     binary /mic/bytes payloads without corrupting the UI).
#
#   - REMOTE DEVICE CONTROL - publishes subscribe/unsubscribe commands to
#     target devices over SENG3030/<day>/<controller>/<target>/<cmd> and
#     monitors all control traffic on the section day to maintain a live
#     mirror of each target device's active subscriptions.
#
#   TOPICS USED
#     SENG3030/#                                  wildcard monitor (received)
#     SENG3030/<day>/+/+/subscribe|unsubscribe    command mirror (received)
#     SENG3030/<day>/<controller>/<target>/subscribe|unsubscribe  (published)
#     SENG3030/<day>/<controller>/hello           presence announcement
#
# THREADING & SYNCHRONIZATION
#   Paho callbacks (_on_connect, _on_disconnect, _on_message) execute on a
#   background thread. Shared state (self.topics, self.device_subs) is guarded
#   by self.lock, while discrete notifications are pushed onto self.events
#   (a thread-safe queue.Queue) for the GUI thread to drain periodically.
#============================================================================

import paho.mqtt.client as mqtt
import os, json, queue, threading, time, ssl

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

DAY_TOPIC = "SENG3030"


# ControlPanelCore - thread-safe MQTT client & state manager
#============================================================================
class ControlPanelCore:

    #------------------------------------------------------------------------
    # __init__ - load JSON configuration and initialize thread-safe state
    #------------------------------------------------------------------------
    def __init__(self, config_path=None):
        self.config_path = config_path or os.path.join(BASE_DIR, "config.json")
        with open(self.config_path, "r", encoding="utf-8") as fh:
            self.config = json.load(fh)

        # Broker & identity settings
        self.broker = self.config["broker"]
        self.port = int(self.config["port"])
        self.day = self.config["day"]
        ca_file = self.config["ca_file"]
        self.ca_path = ca_file if os.path.isabs(ca_file) else os.path.join(BASE_DIR, ca_file)
        self.controller = self.config["controller"]["username"]
        self.targets = list(self.config["targets"])
        self.default_filters = list(self.config.get("default_filters", []))

        # Network client & cross-thread synchronization
        self.client = None
        self.events = queue.Queue()     # background -> GUI event pipeline
        self.lock = threading.Lock()    # guards topics & device_subs dicts

        # Live state 
        self.connected = False
        self.topics = {}                # topic -> {count, preview, t, binary}
        self.device_subs = {t: set() for t in self.targets}

    
    # Connection lifecycle
    #========================================================================

    #------------------------------------------------------------------------
    # connect - configure TLS client and start Paho's background network loop
    #------------------------------------------------------------------------
    def connect(self):
        if self.client is not None:
            return
    
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                                client_id="seng3030-panel-" + str(os.getpid()))
        client.username_pw_set(self.controller,
                                self.config["controller"]["password"])
        client.tls_set(ca_certs=self.ca_path,
                                tls_version=ssl.PROTOCOL_TLS_CLIENT)
    
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message
    
        self.client = client
        client.connect(self.broker, self.port, keepalive=60)
        client.loop_start()             # spawns non-blocking network thread
        self._log("Connecting to {}:{} as {} ...".format(
                                self.broker, self.port, self.controller))

    #------------------------------------------------------------------------
    # disconnect - stop the background network thread and close the socket
    #------------------------------------------------------------------------
    def disconnect(self):
        if self.client is None:
            return
        try:
            self.client.loop_stop()
            self.client.disconnect()
        except Exception as exc:  # pragma: no cover
            self._log("disconnect error: {}".format(exc))
        self.client = None
        self.connected = False

    
    # Remote control commands (published to target M5Stick-C devices)
    #========================================================================

    #------------------------------------------------------------------------
    # command_topic - build SENG3030/<day>/<controller>/<target>/<cmd>
    #------------------------------------------------------------------------
    def command_topic(self, target, cmd):
        return "{}/{}/{}/{}/{}".format(DAY_TOPIC, self.day, self.controller,
                                        target, cmd)

    #------------------------------------------------------------------------
    # send_subscribe - instruct a target device to subscribe to a filter
    # Rejects filters outside SENG3030/ to match the device firmware's whitelist.
    #------------------------------------------------------------------------
    def send_subscribe(self, target, topic_filter):
        if not self._validate_filter(topic_filter):
            self._log("Rejected (not under SENG3030/): {}".format(topic_filter))
            return False
        topic = self.command_topic(target, "subscribe")
        if self.client is None or not self.client.is_connected():
            self._log("Not connected - command not sent")
            return False
        self.client.publish(topic, topic_filter, qos=0)
        with self.lock:
            self.device_subs.setdefault(target, set()).add(topic_filter)
        self._log("-> {} [{}]".format(topic, topic_filter))
        return True

    #------------------------------------------------------------------------
    # send_unsubscribe - instruct a target device to drop a topic filter
    #------------------------------------------------------------------------
    def send_unsubscribe(self, target, topic_filter):
        topic = self.command_topic(target, "unsubscribe")
        if self.client is None or not self.client.is_connected():
            self._log("Not connected - command not sent")
            return False
        self.client.publish(topic, topic_filter, qos=0)
        with self.lock:
            self.device_subs.setdefault(target, set()).discard(topic_filter)
        self._log("-> {} [{}]".format(topic, topic_filter))
        return True

    #------------------------------------------------------------------------
    # send_unsubscribe_all - clear every tracked subscription on a target
    #------------------------------------------------------------------------
    def send_unsubscribe_all(self, target):
        with self.lock:
            filters = sorted(self.device_subs.get(target, set()))
        if not filters:
            self._log("{} has no known subscriptions".format(target))
            return
        for f in filters:
            self.send_unsubscribe(target, f)

    #------------------------------------------------------------------------
    # _validate_filter - ensure filter stays within the SENG3030 namespace
    #------------------------------------------------------------------------
    @staticmethod
    def _validate_filter(topic_filter):
        return isinstance(topic_filter, str) and \
            (topic_filter == DAY_TOPIC or topic_filter.startswith(DAY_TOPIC + "/"))
    
    
    # Thread-safe GUI read helpers
    #========================================================================

    #------------------------------------------------------------------------
    # snapshot_topics - return filtered (topic, count, preview, age_s) rows
    # Sorted by age ascending so the most recently active topics appear first.
    #------------------------------------------------------------------------
    def snapshot_topics(self, filter_text=""):
        now = time.time()
        with self.lock:
            rows = []
            for topic, info in self.topics.items():
                if filter_text and filter_text.lower() not in topic.lower():
                    continue
                rows.append((topic, info["count"], info["preview"],
                             int(now - info["t"])))
        rows.sort(key=lambda r: -r[3])   # sort by time ascending
        rows.sort(key=lambda r: r[3])
        return rows

    #------------------------------------------------------------------------
    # snapshot_devices - return a copy of target -> sorted filter list
    #------------------------------------------------------------------------
    def snapshot_devices(self):
        with self.lock:
            return {t: sorted(self.device_subs.get(t, set()))
                    for t in self.device_subs}

    #------------------------------------------------------------------------
    # drain_events - non-blocking pop of all queued events for the GUI loop
    #------------------------------------------------------------------------
    def drain_events(self):
        out = []
        while True:
            try:
                out.append(self.events.get_nowait())
            except queue.Empty:
                break
        return out

    #------------------------------------------------------------------------
    # _log - enqueue a timestamped status message for the GUI log pane
    #------------------------------------------------------------------------
    def _log(self, message):
        self.events.put(("log", "{} {}".format(
            time.strftime("%H:%M:%S"), message)))

    
    # Paho MQTT callbacks (executed on the background network thread)
    #========================================================================

    #------------------------------------------------------------------------
    # _on_connect - subscribe to course traffic and announce presence
    #------------------------------------------------------------------------
    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code != 0:
            self.connected = False
            self._log("Broker rejected the connection (rc={})".format(reason_code))
            return
        self.connected = True
        self._log("Connected to the MQTT broker")

        # Aggregate everything on SENG3030.
        client.subscribe(DAY_TOPIC + "/#", qos=0)

        # Track every device's subscriptions by listening to the commands.
        client.subscribe("{}/{}/+/+/subscribe".format(DAY_TOPIC, self.day), qos=0)
        client.subscribe("{}/{}/+/+/unsubscribe".format(DAY_TOPIC, self.day), qos=0)

        # Presence announcement below our own base topic
        hello = "{}/{}/{}/hello".format(DAY_TOPIC, self.day, self.controller)
        client.publish(hello, "SENG3030 Control Panel online")

    #------------------------------------------------------------------------
    # _on_disconnect - mark offline and log broker disconnect reason
    #------------------------------------------------------------------------
    def _on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties):
        self.connected = False
        self._log("Disconnected from the MQTT broker (rc={})".format(reason_code))

    #------------------------------------------------------------------------
    # _on_message - update device subscription mirrors and live topic table
    #------------------------------------------------------------------------
    def _on_message(self, client, userdata, message):
        topic = message.topic
        payload = message.payload

        # Control traffic mirror
        # Intercept subscribe/unsubscribe commands sent to any target on our
        # section day (whether issued by us or our teammate) so the UI stays
        # in sync with each device's actual subscription list.
        prefix = "{}/{}/".format(DAY_TOPIC, self.day)
        if topic.startswith(prefix):
            rest = topic[len(prefix):]
            parts = rest.split("/")
            if len(parts) == 3 and parts[2] in ("subscribe", "unsubscribe"):
                publisher, target, cmd = parts
                if target not in self.device_subs:
                    self.device_subs[target] = set()
                try:
                    f = payload.decode("utf-8")
                except UnicodeDecodeError:
                    f = ""
                if f:
                    if cmd == "subscribe":
                        self.device_subs[target].add(f)
                    else:
                        self.device_subs[target].discard(f)
                    self.events.put(("state", (target, cmd, f)))

        # Live topic aggregation
        # Binary audio frames are summarized by byte count; text payloads are
        # decoded safely and truncated to 48 chars for table display.
        is_binary = topic.endswith("/mic/bytes")
        if is_binary:
            preview = "<binary audio, {} bytes>".format(len(payload))
        else:
            try:
                text = payload.decode("utf-8", errors="replace")
            except Exception:
                text = "<undecodable>"
            preview = text if len(text) <= 48 else text[:47] + "..."
        with self.lock:
            info = self.topics.setdefault(topic, {"count": 0, "preview": "", "t": 0.0,
                                                  "binary": False})
            info["count"] += 1
            info["preview"] = preview
            info["t"] = time.time()
            info["binary"] = is_binary
        self.events.put(("topic", (topic, preview)))