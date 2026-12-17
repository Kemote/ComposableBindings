import os
import sys
import json
import time
import asyncio
import logging

# adding path to MQTT common lib
file_path = str(os.path.abspath(__file__))
splited_main_folder = file_path.replace("\\", "/").split("/")
main_folder = "/".join(splited_main_folder[:-2])
sys.path.append(main_folder)

from pathlib import Path
from mqtt_common.mqtt_client import MqttClient


log = logging.getLogger("business")
LOG_DIR = os.getenv("LOG_DIR", "./logs")
SETTINGS_PATH = Path(__file__).resolve().parent / "settings" / "settings.json"


class SubscriptionManager:
    def __init__(self, 
                 mqtt_host=None, 
                 mqtt_port=None, 
                 client_id="business-client-service-id-01",
                 alarms_subs=[],
                 robots_subs=[],
                 settings={}):

        self.settings = settings
        self.max_latency = int(settings.get("max_latency", 100))
        self.topic_status = {}

        # alarms
        self.device_latency_alarms = set()

        # bypass
        self.joint_bypass = set()

        # MQTT client
        self.mqtt_client = MqttClient(mqtt_host, mqtt_port, self._on_mqtt_msg)
        self.mqtt_client.connect(client_id)
        self.alarms_subs = alarms_subs
        self.robots_subs = robots_subs
        for sub in (self.alarms_subs + self.robots_subs):
            self.mqtt_client.subscribe(sub)

    def _on_mqtt_msg(self, client, userdata, msg):
        msg_dict = json.loads(msg.payload.decode())
        topic = msg.topic

        # check timestamp,it will detect that any of devices is not responding
        if "timestamp" not in msg_dict:
            log.warning("No timestamp in %s", msg.topic)
        
        timestamp = int(msg_dict["timestamp"])
        if topic not in self.topic_status:
            self.topic_status[topic] = timestamp

        packet = (topic, msg_dict) 
        # latency alarm
        if timestamp - self.topic_status[topic] > self.max_latency:
            self.device_latency_alarms.add(packet)
            log.warning(f"Topic: {topic} latency exceeds the configured threshold")
        elif packet in self.device_latency_alarms:
            self.device_latency_alarms.discard(packet)

        # joints bypass:
        for key in msg_dict.keys():
            if key.lower().startswith("joint"):
                self.joint_bypass.add(packet)
    

class BusinessProcesor:
    def __init__(self, mqtt_host=None, mqtt_port=None, client_id=None):
        with open(SETTINGS_PATH, "r", encoding="utf-8") as f:
            self.settings = json.load(f)

        alarms_subs = self.settings.get("alarms_subscriptions", [])
        robots_subs = self.settings.get("robots_subscriptions", [])

        self.subs_manager = SubscriptionManager(mqtt_host, 
                                                mqtt_port, 
                                                client_id, 
                                                alarms_subs, 
                                                robots_subs, 
                                                self.settings)


def main():
    business_proc = BusinessProcesor()
    while True:
        continue


if __name__ == "__main__":
    os.makedirs(LOG_DIR, exist_ok=True)
    logging.basicConfig(
        level=logging.DEBUG,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        handlers=[
            logging.StreamHandler(),                                   # shows in docker compose logs
            logging.FileHandler(os.path.join(LOG_DIR, "bridge.log")),  # file on disk
        ],
    )
    logging.getLogger("business").setLevel(logging.WARNING)              # asyncua logs every request at INFO
    main()