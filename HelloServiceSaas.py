# file: app.py
from flask import Flask, jsonify
import logging
import os
import threading
import time
import sys

# ---------- Logging ----------
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

app = Flask(__name__)

def running_in_ecs() -> bool:
    """
    Detect ECS by standard metadata env vars.
    """
    return bool(
        os.getenv("ECS_CONTAINER_METADATA_URI_V4")
        or os.getenv("ECS_CONTAINER_METADATA_URI")
        or (os.getenv("AWS_EXECUTION_ENV", "").upper().startswith("AWS_ECS"))
    )

# ---------- One-time "helloworld" on ECS startup ----------
def write_helloworld_once():
    if running_in_ecs():
        logger.info("helloworld")
        print("helloworld", flush=True)  # stdout too (visible in CloudWatch logs)

write_helloworld_once()

# ---------- Auto-shutdown thread ----------
def auto_shutdown(delay_sec: int = 30):
    logger.info("Auto-shutdown timer started for %s seconds", delay_sec)
    time.sleep(delay_sec)
    logger.info("Auto-shutdown triggered after %s seconds — exiting now", delay_sec)
    # Flush logs before exit
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(0)

# Start background timer thread
shutdown_thread = threading.Thread(target=auto_shutdown, args=(30,), daemon=True)
shutdown_thread.start()

# ---------- Minimal endpoints ----------
@app.route("/", methods=["GET"])
def root():
    return "helloworld\n", 200, {"Content-Type": "text/plain; charset=utf-8"}

@app.route("/health", methods=["GET"])
def health():
    return jsonify(status="healthy"), 200

# ---------- Main ----------
if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    logger.info("Starting Flask app on port %s (will terminate after 30s)", port)
    app.run(host="0.0.0.0", port=port, threaded=False)
