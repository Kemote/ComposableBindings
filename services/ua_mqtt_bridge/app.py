import time
import os
import logging


os.makedirs("/logs", exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[
        logging.StreamHandler(),                  # still shows in docker compose logs
        logging.FileHandler("/logs/bridge.log"),  # file on disk
    ],
)
log = logging.getLogger("bridge")
log.info("bridge started")


while True:
    log.info("CHUJOW 1000")
    time.sleep(1)