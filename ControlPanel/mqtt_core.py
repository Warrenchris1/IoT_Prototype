import paho.mqtt.client as mqtt
import os, json, queue, threading

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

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