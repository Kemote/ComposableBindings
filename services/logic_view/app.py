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
                 subscriptions=[],
                 ):

        # MQTT client
        self.mqtt_client = MqttClient(mqtt_host, mqtt_port, self._on_mqtt_msg)
        self.mqtt_client.connect(client_id)
        for sub in subscriptions:
            self.mqtt_client.subscribe(sub)

        self.lastest = {}

    def _on_mqtt_msg(self, client, userdata, msg):
        self.lastest[msg.topic] = [client, 
                                   json.loads(msg.payload.decode())]


class ViewLogic:
    def __init__(self, mqtt_host=None, mqtt_port=None, client_id=None):
        self.settings = {}
        self._last_published = {}
        self._task = None
        self._load_settings()
        self.base_topic = self.settings.get("base_topic", "business")    

        # configure MQTT
        subscriptions = self.settings.get("subscriptions", [])
        self.subs_mgr = SubscriptionManager(mqtt_host, 
                                            mqtt_port, 
                                            client_id, 
                                            subscriptions
                                            )
        self.reactions = self.settings["reactions"]
        # create shortcut to MQTT client
        self.mqtt_client = self.subs_mgr.mqtt_client

    def start(self):
        self.stop()
        self._task = asyncio.create_task(self._process())
        log.info("Business client started")

    def stop(self):
        if self._task:
            self._task.cancel()
            self._task=None
            log.info("Business client stopped")

    def update_settings(self):
        self.stop()
        self._load_settings()
        self.start()

    def _load_settings(self):
        with open(SETTINGS_PATH, "r", encoding="utf-8") as f:
            self.settings = json.load(f)

    async def _process(self):
        while True:
            for topic, (client, data) in self.subs_mgr.lastest.items():
                status = data.get("status")
                device_id = data.get("deviceId")

        await asyncio.sleep(0.05)
