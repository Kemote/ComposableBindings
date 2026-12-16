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

from mqtt_common.mqtt_client import MqttClient


class BusinessClientSub:
    def __init__(self, mqtt_host=None, mqtt_port=None, client_id="business-client-service-id-01"):
        self.mqtt_client = MqttClient(mqtt_host, mqtt_port, self._on_mqtt_msg)
        self.mqtt_client.connect(client_id)

        # subscribe alarms:
        self.mqtt_client.subscribe("alarms/#")

        # subscribe physical arms:
        self.mqtt_client.subscribe("urn/monkearm/arm/Arm_2805A5C4EF34")


    @staticmethod
    def _on_mqtt_msg(client, userdata, msg):
        print(f"Received `{msg.payload.decode()}` from `{msg.topic}` topic")


if __name__ == "__main__":
    client_sub = BusinessClientSub()
    while True:
        time.sleep(1)