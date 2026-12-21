import os
import logging

from paho.mqtt import client as mqtt_client



log = logging.getLogger("mqtt_client")
LOG_DIR = "./logs"


class MqttClient:
    def __init__(self, host=None, port=None, on_msg_fn=None, subscriptions=None):
        self._client = None
        self._host = host or os.environ.get("MQTT_HOST") or "localhost"
        self._port = int(port or os.environ.get("MQTT_PORT") or 1883)
        self._on_msg = on_msg_fn or self._deffault_on_msg
        self._subscriptions = subscriptions

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            log.info("MQTT Client: Connected")
            self._subscribe()
        else:
            log.warning(f"MQTT Client: Failed to connect, return code {reason_code}")

    def _subscribe(self):
        if self._subscriptions:
            for topic_data in self._subscriptions:
                self._client.subscribe(
                    topic_data["topic"], 
                    qos=topic_data["qos"]
                    )
        
    @staticmethod
    def _deffault_on_msg(client, userdata, msg):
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

        self._client.loop_start()

    def publish(self, topic, msg, qos=1, retain=False):
        result = self._client.publish(topic, msg, qos=qos, retain=retain)
        if result[0] == 0:
            return True, f"Msg {msg} to topic {topic} sended successful"
        else:
            return False, f"Failed to send message to topic {topic}"

    # def subscribe(self, topic, qos=1):
    #     self._client.subscribe(topic, qos=qos)
