import os
import sys
import json
import math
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


log = logging.getLogger("view")
LOG_DIR = os.getenv("LOG_DIR", "./logs")
SETTINGS_PATH = Path(__file__).resolve().parent / "settings" / "settings.json"


class SubscriptionManager:
    def __init__(self, 
                 mqtt_host=None, 
                 mqtt_port=None, 
                 client_id="view-client-service-id-01",
                 subscriptions=None,
                 ):

        # MQTT client
        self.mqtt_client = MqttClient(
            mqtt_host, 
            mqtt_port, 
            self._on_mqtt_msg, 
            subscriptions)
        self.mqtt_client.connect(client_id)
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
        self.base_topic = self.settings.get("base_topic", "visual")    

        # configure MQTT
        subscriptions = self.settings.get("subscriptions", [])
        self.subs_mgr = SubscriptionManager(mqtt_host, 
                                            mqtt_port, 
                                            client_id, 
                                            subscriptions)
        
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

    def _get_joints_viz_data(self, data):
        joints_data = {}
        for key, value_dict in data.items():
            if key.lower().startswith("joint"):
                position = value_dict.get("position", {})
                status = position.get("status")
                value = position.get("value")
                if status == "Good" and value is not None:
                    joints_data[key] = {"position": math.degrees(value), "status": status}
                else:
                    joints_data[key] = {"position": None, "status": status}
        return joints_data

    async def _process(self):
        while True:
            for topic, (client, data) in self.subs_mgr.lastest.items():
                # check status only for devices
                status = data.get("status")
                if topic.startswith("business/devices"):
                    device_id = data.get("deviceId")
                    joints_data = self._get_joints_viz_data(data)
                    viz_data = {
                        "timestamp": int(time.time() * 1000),
                        "joints": joints_data
                    }
                    status_reactions = self.reactions.get("status")
                    if status_reactions:
                        viz_data["material_overwrite"] = status_reactions.get(status, [None, None])

                    if viz_data == self._last_published.get(device_id):
                        continue

                    # publish on MQTT
                    self._last_published[device_id] = viz_data
                    msg_topic = f"{self.base_topic}/{device_id}"
                    result, msg = self.mqtt_client.publish(msg_topic , json.dumps(viz_data), retain=True)
                    if result:
                        log.debug(msg)
                    else:
                        log.warning(msg)

            await asyncio.sleep(0.05)


async def main():
    view_proc = ViewLogic()
    view_proc.start()
    await view_proc._task


if __name__ == "__main__":
    os.makedirs(LOG_DIR, exist_ok=True)
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "WARNING").upper(),                # LOG_LEVEL=DEBUG in compose to debug one service
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        handlers=[
            logging.StreamHandler(),                                   # shows in docker compose logs
            logging.FileHandler(os.path.join(LOG_DIR, "view.log")),  # file on disk
        ],
    )
    asyncio.run(main())