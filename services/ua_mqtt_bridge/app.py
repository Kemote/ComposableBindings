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
READ_PERIOD = 1     # seconds between reads while connected TODO: change it for future production environment
TIMEOUT = 5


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
                    # look the index up on every connection: a restarted server may number namespaces differently
                    self.ns_idx = await client.get_namespace_index(self.ns)

                    # browse once per connection
                    var_nodes = await self._get_var_nodes(client, [client.nodes.objects])
                    log.info("%s: connected, %d variables in %s", self.url, len(var_nodes), self.ns)

                    # stay connected and read; a lost connection makes read_attributes raise
                    while True:
                        data_values = await client.read_attributes(var_nodes)
                        
                        # preapre data for MQTT
                        topic_payload_dict = defaultdict(dict)
                        split_namespace = self.ns.split(":")
                        for node, dv in zip(var_nodes, data_values): 
                            if dv.StatusCode.name:
                                split_ident = node.nodeid.Identifier.split(".")
                                topic = f"{'/'.join(split_namespace)}/{split_ident[0]}"

                                
                                values = topic_payload_dict[topic].get(split_ident[1])
                                if not values:
                                    values = topic_payload_dict[topic][split_ident[1]] = {}

                                ident_len = len(split_ident)
                                if ident_len == 3:
                                    values[split_ident[2]] = (dv.Value.Value, dv.StatusCode.name)
                                
                                else:
                                    properties = topic_payload_dict[topic].get("properties")
                                    if not properties:
                                        properties = topic_payload_dict[topic]["properties"] = {}
                                    properties[split_ident[1]] = (dv.Value.Value, dv.StatusCode.name)

                                # reommended timestamp for cummunicaiton is in milisecounds
                                timestamp = time.time_ns() / 1000000
                                topic_payload_dict[topic]["timestamp"] = timestamp

                        
                        for topic, data in topic_payload_dict.items():
                            is_sended, send_msg = self.mqtt_client.publish(topic, json.dumps(data))
                            log.info(send_msg)
                            if not is_sended:
                                log.warning(f"Message with topic: {topic}, payload: {data} publish unsuccessful")

                        await asyncio.sleep(READ_PERIOD)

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
    url="opc.tcp://localhost:4840/monkeArm"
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