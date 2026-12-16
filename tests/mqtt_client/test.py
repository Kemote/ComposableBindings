import os
import sys
import time
import asyncio
import subprocess
import unittest


file_path = str(os.path.abspath(__file__))
splited_main_folder = file_path.replace("\\", "/").split("/")
main_folder = "/".join(splited_main_folder[:-3])
sys.path.append(main_folder)

from services.mqtt_common.mqtt_client import MqttClient


HOST = "localhost"
PORT = 1883
NUMBER_OF_MSG = 100
RECEIVED_MSG = 0

# Dockers
try:
    # stop all dockers
    subprocess.run(["docker", "stop", *subprocess.check_output(
        ["docker", "ps", "-q"], text=True
    ).split()], check=False)

except Exception as err:
    print(err)

try:
    # start MQTT docker
    subprocess.run(
    ["docker", "compose", "-f", "infra/docker-compose.yml", "up", "-d", "mosquitto"],
    check=True,)

except Exception as err:
    print(err)


# configure MQTT server
def on_msg(client, userdata, msg):
    print(f"Received `{msg.payload.decode()}` from `{msg.topic}` topic")
    global RECEIVED_MSG
    RECEIVED_MSG += 1

print("Connecting to the server")
mqtt_client = MqttClient(HOST, PORT, on_msg)
mqtt_client.connect("test_client")


# configure test
async def subscribe(topic):
    mqtt_client.subscribe(topic)


async def publish(topic, msg):
    mqtt_client.publish(topic, msg)


async def test(topic, msg):
    asyncio.create_task(subscribe(topic))
    for x in range(NUMBER_OF_MSG):
        asyncio.create_task(publish(topic, f"{msg}_{x}"))
    
    deadline = time.time() + 5
    while RECEIVED_MSG < NUMBER_OF_MSG and time.time() < deadline:
        await asyncio.sleep(0.01)

    assert RECEIVED_MSG == NUMBER_OF_MSG, f"Assertation failed! Got {RECEIVED_MSG} of {NUMBER_OF_MSG}"


topic = "test/topic"
msg = "testMsg"
asyncio.run(test(topic, msg))
