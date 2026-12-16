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

from asyncua import Client, ua
from mqtt_common.mqtt_client import MqttClient
from collections import defaultdict


log = logging.getLogger("bridge")
LOG_DIR = os.getenv("LOG_DIR", "./logs")
RETRY_PERIOD = 5    # seconds between connection attempts
UA_SUB_INTERVAL = 50
TIMEOUT = 5


class UaSubHandler:
    def __init__(self, namespace, mqtt_client):
        super().__init__()
        split_namespace = namespace.split(":")
        self.mqtt_client = mqtt_client
        self.base_topic = "/".join(split_namespace)
        self.state = {}
        # self.changed_topics = set()

    def datachange_notification(self, node, val, data):
        split_node = node.nodeid.Identifier.split(".")
        topic = f"{self.base_topic}/{split_node[0]}"
        self._update_data(topic, split_node[1:], val, data)
        
        # publish MQTT message
        payload = json.dumps(self.state[topic])
        self.mqtt_client.publish(topic, payload)

        print(node.nodeid.Identifier, val, data)   

    def _update_data(self, topic, dict_keys, val, data):
        dv = data.monitored_item.Value
        topic_data = self.state.get(topic)
        if not topic_data:
            topic_data = self.state[topic] = {}

        timestamp = int(dv.SourceTimestamp.timestamp() * 1000)   
        topic_data["timestamp"] = timestamp

        current_key = dict_keys[0]
        while len(dict_keys) > 1:
            current_key = dict_keys[0]
            current_topic_data = topic_data.get(current_key)
            if not current_topic_data:
                topic_data[current_key] = {}
                current_topic_data = topic_data[current_key]
            dict_keys.pop(0)
            topic_data = current_topic_data

        topic_data[dict_keys[0]] = {"value": val, "status": dv.StatusCode.name}


class UaClient:
    def __init__(self, url, namespace, client_id="some-client-id-1234"):
        self.url = url
        self.ns = namespace
        self.ns_idx = None
        self._task : asyncio.Task = None

        #configure MQTT client
        self.mqtt_client = MqttClient()
        self.mqtt_client.connect(client_id)

    def start(self):
        self.stop()
        self._task = asyncio.create_task(self._run())

    def stop(self):
        if self._task:
            self._task.cancel()
            self._task = None
            log.info("OPC UA client stoped")
        
    async def _run(self):
        while True:
            try:
                async with Client(url=self.url, timeout=TIMEOUT) as client:
                    ua_subscription = await client.create_subscription(UA_SUB_INTERVAL, UaSubHandler(self.ns, self.mqtt_client))
                    self.ns_idx = await client.get_namespace_index(self.ns)
                    var_nodes = await self._get_var_nodes(client, [client.nodes.objects])
                    log.info("%s: connected, %d variables in %s", self.url, len(var_nodes), self.ns)
                    await ua_subscription.subscribe_data_change(var_nodes)
                    
                    while True:
                        await client.check_connection()         # raises if the connection is lost
                        await asyncio.sleep(1)
            
            except asyncio.CancelledError:
                raise

            except (ConnectionError, TimeoutError, OSError) as err:     # expected: server down or unreachable
                log.warning("%s: %s: %s; retrying in %d s", self.url, type(err).__name__, err, RETRY_PERIOD)

            except Exception:                                          # a bug: log with the traceback
                log.exception("%s: unexpected error; retrying in %d s", self.url, RETRY_PERIOD)

            await asyncio.sleep(RETRY_PERIOD)

    async def _get_var_nodes(self, client, nodes, collected_val=None):
        if collected_val is None:
            collected_val = []
        
        children = []
        browse_results = await client.browse_nodes(nodes)

        for parent, result in browse_results:
            for ref in result.References:
                if ref.NodeId.NamespaceIndex == self.ns_idx:
                    if ref.NodeClass == ua.NodeClass.Variable:
                        collected_val.append(client.get_node(ref.NodeId))
                    elif ref.NodeClass == ua.NodeClass.Object:
                        children.append(client.get_node(ref.NodeId))

        if children:
            await self._get_var_nodes(client, children, collected_val)

        return collected_val
            

async def main():
    log.info("OPC UA MQTT Bridge starting up...")
    url= os.environ.get("UA_URL") or "opc.tcp://localhost:4840/monkeArm"
    ns="urn:monkearm:arm"
    ua_client = UaClient(url, ns)
    ua_client.start()
    await ua_client._task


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
    asyncio.run(main())