import asyncio
import os
import logging
from asyncua import Client, ua


log = logging.getLogger("bridge")


LOG_DIR = os.getenv("LOG_DIR", "./logs")
RETRY_PERIOD = 5    # seconds between connection attempts
READ_PERIOD = 5     # seconds between reads while connected TODO: change it for future production environment
TIMEOUT = 5


class UaClient:
    def __init__(self, url, namespace):
        self.url = url
        self.ns = namespace
        self.ns_idx = None
        self._task : asyncio.Task = None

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
                        for node, dv in zip(var_nodes, data_values):
                            print(node.nodeid.Identifier, dv.Value.Value, dv.StatusCode.name)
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
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        handlers=[
            logging.StreamHandler(),                                   # shows in docker compose logs
            logging.FileHandler(os.path.join(LOG_DIR, "bridge.log")),  # file on disk
        ],
    )
    logging.getLogger("asyncua").setLevel(logging.WARNING)              # asyncua logs every request at INFO
    asyncio.run(main())