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