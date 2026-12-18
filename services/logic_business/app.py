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
        self.lastest[msg.topic] = [time.monotonic(), 
                                   client, 
                                   json.loads(msg.payload.decode())]

        
class BusinessProcesor:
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

    def _get_device_id(self, data):
        """
        method which will get device id from databse or something like that
        currently it's just bypass MacAddress
        """
        mac = data.get("MacAddress", {}).get("value")
        if mac:
            subtopic = "/devices/"
            data["deviceId"] = mac
        else:
            subtopic = "/"
        return data, subtopic
    
    def _load_settings(self):
        with open(SETTINGS_PATH, "r", encoding="utf-8") as f:
            self.settings = json.load(f)

    def _has_bad_values(self, data):
        for key, joint in data.items():
            if key.startswith("Joint") and joint["position"]["status"] != "Good":
                return True
        return False

    async def _process(self):
        while True:
            stale_threshold = self.settings["alarms"]["staled_threshold"]

            for topic, (last_seen, client, data) in self.subs_mgr.lastest.items():
                status = "staled" if time.monotonic() - last_seen > stale_threshold else "active"

                # check device status 
                if time.monotonic() - last_seen > stale_threshold:
                    status = "staled"
                elif self._has_bad_values(data):
                    status = "fault"
                else:
                    status = "active"

                data["status"] = status

                # check if any data is new
                if self._last_published.get(topic) == (last_seen, status):
                    continue
                else:
                    self._last_published[topic] = (last_seen, status)

                
                # recognize if its a device
                data, subtopic = self._get_device_id(data)
                msg_topic = f"{self.base_topic}{subtopic}{topic.split('/')[-1]}"
                
                # publish on MQTT
                status, msg = self.mqtt_client.publish(msg_topic , json.dumps(data), retain=True)
                if status:
                    log.debug(msg)
                else:
                    log.warning(msg)

            await asyncio.sleep(0.05)


async def main():
    business_proc = BusinessProcesor()
    business_proc.start()
    await business_proc._task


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
    asyncio.run(main())