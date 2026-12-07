import paho.mqtt.client as mqtt
import os, json, queue, threading, time

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

DAY_TOPIC = "SENG3030"

class ControlPanelCore:

    def __init__(self, config_path=None):
        self.config_path = config_path or os.path.join(BASE_DIR, "config.json")
        with open(self.config_path, "r", encoding="utf-8") as fh:
            self.config = json.load(fh)

        self.broker = self.config["broker"]
        self.port = int(self.config["port"])
        self.day = self.config["day"]
        ca_file = self.config["ca_file"]
        self.ca_path = ca_file if os.path.isabs(ca_file) else os.path.join(BASE_DIR, ca_file)
        self.controller = self.config["controller"]["username"]
        self.targets = list(self.config["targets"])
        self.default_filters - list(self.config.get("default_filters", []))

        self.client = None
        self.events = queue.Queue()
        self.lock = threading.Lock()

        self.connected = False
        self.topics = {}
        self.device_subs = {t: set() for t in self.targets}

    # Connect (non-blocking) and start the network thread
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
        client.loop_start()
        self._log("Connecting to {}:{} as {} ...".format(
                                self.broker, self.port, self.controller))

    # Stop the network thread and disconnect cleanly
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

    # SENG3030/<day>/<controller>/<target>/<cmd>
    def command_topic(self, target, cmd):
        return "{}/{}/{}/{}/{}".format(DAY_TOPIC, self.day, self.controller,
                                        target, cmd)

    # Tell a device to subscribe to a filter.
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

    # Tell a device to unsubscribe from a filter.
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

    # Unsubscribe a device from every filter we know about.
    def send_unsubscribe_all(self, target):
        with self.lock:
            filters = sorted(self.device_subs.get(target, set()))
        if not filters:
            self._log("{} has no known subscriptions".format(target))
            return
        for f in filters:
            self.send_unsubscribe(target, f)

    @staticmethod
    def _validate_filter(topic_filter):
        return isinstance(topic_filter, str) and \
            (topic_filter == DAY_TOPIC or topic_filter.startswith(DAY_TOPIC + "/"))
    
    
    # List of topic, count, preview, age_s sorted by most recent.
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

    # dict: target -> sorted list of filters.
    def snapshot_devices(self):
        with self.lock:
            return {t: sorted(self.device_subs.get(t, set()))
                    for t in self.device_subs}

    # Pop every pending event (list of strings) for the GUI/log
    def drain_events(self):
        out = []
        while True:
            try:
                out.append(self.events.get_nowait())
            except queue.Empty:
                break
        return out


    def _log(self, message):
        self.events.put(("log", "{} {}".format(
            time.strftime("%H:%M:%S"), message)))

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

    def _on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties):
        self.connected = False
        self._log("Disconnected from the MQTT broker (rc={})".format(reason_code))

    def _on_message(self, client, userdata, message):
        topic = message.topic
        payload = message.payload

        # Track device subscription state.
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

        # Aggregate the topic list.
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
