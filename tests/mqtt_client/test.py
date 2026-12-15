import os
import sys
import asyncio
import subprocess

file_path = str(os.path.abspath(__file__))
splited_main_folder = file_path.replace("\\", "/").split("/")
main_folder = "/".join(splited_main_folder[:-3])
sys.path.append(main_folder)

from services.mqtt_common.mqtt_client import MqttClient


HOST = "localhost"
PORT = 1883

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

# connect to MQTT server
print("Connecting to the server")
mqtt_client = MqttClient(HOST, PORT)
mqtt_client.connect("test_client")


async def subscribe(topic):
    mqtt_client.subscribe(topic)


async def publish(topic, msg):
    mqtt_client.publish(topic, msg)


async def test(topic, msg):
    asyncio.create_task(subscribe(topic))

    for x in range(10):
        asyncio.create_task(publish(topic, f"{msg}_{x}"))
        await asyncio.sleep(1)

topic = "test/topic"
msg = "testMsg"
asyncio.run(test(topic, msg))
