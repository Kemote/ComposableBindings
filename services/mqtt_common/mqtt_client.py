import os
import logging

from paho.mqtt import client as mqtt_client



log = logging.getLogger("mqtt_client")
LOG_DIR = "./logs"


class MqttClient:
    def __init__(self, host=None, port=None):
        self._client = None
        self._host = host or os.environ.get("MQTT_HOST") or "localhost"
        self._port = int(port or os.environ.get("MQTT_PORT") or 1883)

    @staticmethod
    def _on_connect(client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            log.info("MQTT Client: Connected")
        else:
            log.warning(f"MQTT Client: Failed to connect, return code {reason_code}")

    @staticmethod
    def _on_msg(client, userdata, msg):
        print(f"Received `{msg.payload.decode()}` from `{msg.topic}` topic")
        log.info(f"Received `{msg.payload.decode()}` from `{msg.topic}` topic")

    def connect(self, client_id : str):
        # client_id - str which represent client
        self._client = mqtt_client.Client(
            client_id=client_id,
            transport="tcp",
            callback_api_version=mqtt_client.CallbackAPIVersion.VERSION2,
            protocol=mqtt_client.MQTTv5
        )

        self._client.on_connect = self._on_connect
        self._client.on_message = self._on_msg
        try:
            self._client.connect(self._host, self._port)
        
        except ConnectionRefusedError:
            log.warning(f"MQTT Client: [Error 111] Cannot connect to MQTT server with provided data: host: {self._host}, port: {self._port}")

        except Exception as err:
            log.debug(f"MQTT Client: Trobule with connecting to MQTT server: {err}")


    def publish(self, topic, msg, qos=1, retain=False):
        result = self._client.publish(topic, msg, qos=qos, retain=retain)
        if result[0] == 0:
            return True, f"Msg {msg} to topic {topic} sended successful"
        else:
            return False, f"Failed to send message to topic {topic}"

    def subscribe(self, topic, loop_forever=True):
        self._client.subscribe(topic)
        if loop_forever:
            self._client.loop_start()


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
    logging.getLogger("asyncua").setLevel(logging.WARNING)              # asyncua logs every request at INFO

    client = MqttClient(host="localhost", port=1883)
    client.connect("publish-1212")

    # client.subscribe("Test/Test2")
    
    is_sended, msg = client.publish("Test/Test2", "blabla")
    # print(msg)