#!/usr/bin/env python3

import os
import json
import time
import uuid
import logging
import threading
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler

import paho.mqtt.client as mqtt
from influxdb import InfluxDBClient


# ============================================================
# 1. CONFIGURATION
# ============================================================

BBB_ID = "BBB_01"

# Local MQTT
LOCAL_MQTT_HOST = "127.0.0.1"
LOCAL_MQTT_PORT = 1883
LOCAL_MQTT_KEEPALIVE = 60

TOPIC_SUB_NODE1 = "greenhouse/node1/telemetry"
TOPIC_SUB_NODE2 = "greenhouse/node2/telemetry"
TOPIC_SUB_NODE3 = "greenhouse/node3/telemetry"

TOPIC_SUB_NODE3_HEARTBEAT = "greenhouse/ESP32_NODE3/heartbeat"
TOPIC_SUB_ACTUATOR_STATE = "greenhouse/+/actuator_state"

# InfluxDB
INFLUX_HOST = "127.0.0.1"
INFLUX_PORT = 8086
INFLUX_DATABASE = "greenhouse"

# EMQX Cloud
CLOUD_HOST = "iotagriculture.ap.vn"
CLOUD_PORT = 8883

CLOUD_USERNAME = os.getenv("EMQX_USERNAME", "bbb_01")
CLOUD_PASSWORD = "rWKDs4FJKJPTRSf"

CLOUD_CLIENT_ID = "BBB_01_Telemetry_Bridge"

CLOUD_TELEMETRY_TOPIC = "iot/BBB_01/telemetry"
CLOUD_ACTUATOR_STATE_TOPIC = "iot/BBB_01/actuator_state"

MQTT_QOS = 1

# SD CARD
SD_ROOT = "/mnt/sdcard"

INFLUX_PENDING_FILE = (
    SD_ROOT + "/telemetry/pending/influx_pending.jsonl"
)

CLOUD_PENDING_FILE = (
    SD_ROOT + "/telemetry/pending/cloud_pending.jsonl"
)

PUMP_STATE_FILE = (
    SD_ROOT + "/pump/pump_state.json"
)

TANK_STATE_FILE = (
    SD_ROOT + "/telemetry/node3_tank.json"
)

HEARTBEAT_STATE_FILE = (
    SD_ROOT + "/telemetry/heartbeat.json"
)

ACTUATOR_STATE_FILE = (
    SD_ROOT + "/telemetry/actuator_state.json"
)

ACTUATOR_HISTORY_FILE = (
    SD_ROOT + "/logs/actuator_history.jsonl"
)

LOG_FILE = SD_ROOT + "/logs/bridge.log"


# ============================================================
# 2. GLOBAL STATE
# ============================================================

influx_client = None
local_client = None
cloud_client = None

cloud_connected = False

file_lock = threading.RLock()
influx_lock = threading.Lock()

cloud_event = threading.Event()
influx_event = threading.Event()

logger = logging.getLogger("BBB_Bridge")


# ============================================================
# 3. STORAGE INITIALIZATION
# ============================================================

def initialize_storage():

    directories = [
        SD_ROOT + "/influxdb/meta",
        SD_ROOT + "/influxdb/data",
        SD_ROOT + "/influxdb/wal",
        SD_ROOT + "/pump",
        SD_ROOT + "/telemetry",
        SD_ROOT + "/telemetry/pending",
        SD_ROOT + "/logs",
        SD_ROOT + "/config",
    ]

    for directory in directories:
        os.makedirs(directory, exist_ok=True)

    if not os.path.exists(PUMP_STATE_FILE):

        initial_state = {
            "ESP32_NODE1": {"pump1": 0},
            "ESP32_NODE2": {"pump1": 0}
        }

        atomic_write_json(
            PUMP_STATE_FILE,
            initial_state
        )

    if not os.path.exists(ACTUATOR_STATE_FILE):
        atomic_write_json(ACTUATOR_STATE_FILE, {})

    if not os.path.exists(HEARTBEAT_STATE_FILE):
        atomic_write_json(HEARTBEAT_STATE_FILE, {})


def setup_logging():

    logger.setLevel(logging.INFO)

    formatter = logging.Formatter(
        "%(asctime)s [%(levelname)s] %(message)s"
    )

    file_handler = RotatingFileHandler(
        LOG_FILE,
        maxBytes=5 * 1024 * 1024,
        backupCount=5
    )

    file_handler.setFormatter(formatter)

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)


# ============================================================
# 4. TIME AND JSON STORAGE
# ============================================================

def utc_timestamp():

    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def atomic_write_json(path, data):

    directory = os.path.dirname(path)

    os.makedirs(directory, exist_ok=True)

    temporary = path + ".tmp"

    with file_lock:

        with open(temporary, "w") as file:

            json.dump(
                data,
                file,
                indent=4,
                ensure_ascii=False
            )

            file.flush()
            os.fsync(file.fileno())

        os.replace(temporary, path)


def read_json(path, default=None):

    if default is None:
        default = {}

    try:

        with open(path, "r") as file:
            return json.load(file)

    except (IOError, ValueError):
        return default


def append_jsonl(path, data):

    directory = os.path.dirname(path)

    os.makedirs(directory, exist_ok=True)

    line = json.dumps(
        data,
        ensure_ascii=False
    )

    with file_lock:

        with open(path, "a") as file:

            file.write(line + "\n")

            file.flush()
            os.fsync(file.fileno())


def read_first_jsonl(path):

    if not os.path.exists(path):
        return None

    with file_lock:

        with open(path, "r") as file:

            for line in file:

                line = line.strip()

                if not line:
                    continue

                try:
                    return json.loads(line)

                except ValueError:
                    logger.error(
                        "Invalid JSONL record in %s",
                        path
                    )

    return None


def remove_jsonl_item(path, item_id):

    if not os.path.exists(path):
        return

    temporary = path + ".tmp"

    with file_lock:

        with open(path, "r") as source:
            lines = source.readlines()

        with open(temporary, "w") as target:

            for line in lines:

                try:
                    item = json.loads(line)

                    if item.get("id") == item_id:
                        continue

                except ValueError:
                    pass

                target.write(line)

            target.flush()
            os.fsync(target.fileno())

        os.replace(temporary, path)


# ============================================================
# 5. VALIDATION
# ============================================================

def validate_sensor_value(value):

    if isinstance(value, bool):
        raise ValueError("Sensor value cannot be boolean.")

    return round(float(value), 1)


def validate_actuator_value(value):

    if isinstance(value, bool) or value not in (0, 1):
        raise ValueError("Actuator value must be 0 or 1.")

    return int(value)


def validate_tank_status(value):

    if isinstance(value, bool) or value not in (0, 1):
        raise ValueError("tank_status must be 0 or 1.")

    return int(value)


def validate_command_id(value):

    if value is None:
        return None

    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or value <= 0
    ):
        raise ValueError("Invalid command_id.")

    return value


# ============================================================
# 6. INFLUXDB
# ============================================================

def connect_influxdb():

    global influx_client

    try:

        client = InfluxDBClient(
            host=INFLUX_HOST,
            port=INFLUX_PORT,
            database=INFLUX_DATABASE
        )

        client.create_database(INFLUX_DATABASE)
        client.switch_database(INFLUX_DATABASE)
        client.ping()

        with influx_lock:

            if influx_client is not None:
                influx_client.close()

            influx_client = client

        logger.info("InfluxDB connected.")

        influx_event.set()

        return True

    except Exception:

        logger.exception("InfluxDB connection failed.")

        return False


def write_influx_point(point):

    if influx_client is None:
        return False

    try:

        with influx_lock:

            if influx_client is None:
                return False

            result = influx_client.write_points([point])

        return bool(result)

    except Exception:

        logger.exception("InfluxDB write failed.")

        return False


def save_influx_point(point):

    if write_influx_point(point):
        return True

    append_jsonl(
        INFLUX_PENDING_FILE,
        {
            "id": str(uuid.uuid4()),
            "point": point
        }
    )

    influx_event.set()

    logger.warning(
        "InfluxDB point queued for retry."
    )

    return False


def influx_worker():

    last_reconnect = 0

    while True:

        if influx_client is None:

            now = time.monotonic()

            if now - last_reconnect >= 15:

                connect_influxdb()
                last_reconnect = now

        item = read_first_jsonl(INFLUX_PENDING_FILE)

        if item is not None and influx_client is not None:

            point = item.get("point")

            if point and write_influx_point(point):

                remove_jsonl_item(
                    INFLUX_PENDING_FILE,
                    item.get("id")
                )

                logger.info(
                    "Recovered pending InfluxDB record."
                )

                continue

        time.sleep(3)


# ============================================================
# 7. CLOUD DURABLE QUEUE
# ============================================================

def queue_cloud_message(topic, payload):

    item = {
        "id": str(uuid.uuid4()),
        "topic": topic,
        "payload": payload,
        "queued_at": utc_timestamp()
    }

    append_jsonl(
        CLOUD_PENDING_FILE,
        item
    )

    cloud_event.set()


def publish_to_cloud(topic, payload):

    queue_cloud_message(topic, payload)

    logger.info(
        "Cloud message queued: %s",
        topic
    )


def cloud_worker():

    while True:

        if not cloud_connected or cloud_client is None:

            cloud_event.wait(timeout=3)
            cloud_event.clear()

            continue

        item = read_first_jsonl(CLOUD_PENDING_FILE)

        if item is None:

            cloud_event.wait(timeout=2)
            cloud_event.clear()

            continue

        try:

            result = cloud_client.publish(
                item["topic"],
                json.dumps(item["payload"]),
                qos=MQTT_QOS,
                retain=False
            )

            if result.rc != mqtt.MQTT_ERR_SUCCESS:

                logger.warning(
                    "Cloud publish failed. rc=%s",
                    result.rc
                )

                time.sleep(3)
                continue

            result.wait_for_publish(timeout=10)

            if not result.is_published():

                logger.warning(
                    "Cloud publish timeout: %s",
                    item["topic"]
                )

                time.sleep(3)
                continue

            remove_jsonl_item(
                CLOUD_PENDING_FILE,
                item["id"]
            )

            logger.info(
                "Cloud message delivered: %s",
                item["topic"]
            )

        except Exception:

            logger.exception(
                "Cloud worker error."
            )

            time.sleep(3)


# ============================================================
# 8. NODE1 TELEMETRY
# ESP32_NODE1 -> ZONE 1
# ============================================================

def forward_node1_telemetry(msg):

    try:

        data = json.loads(
            msg.payload.decode("utf-8")
        )

        esp32_id = data.get(
            "esp32_id",
            "ESP32_NODE1"
        )

        if esp32_id != "ESP32_NODE1":
            raise ValueError("Invalid Node1 identity.")

        temperature = validate_sensor_value(
            data["temperature"]
        )

        humidity = validate_sensor_value(
            data["humidity"]
        )

        soil_moisture = validate_sensor_value(
            data["soil_1"]
        )

        light = validate_sensor_value(
            data["light"]
        )

        water_flow = validate_sensor_value(
            data.get("water_flow", 0)
        )

        water_volume = validate_sensor_value(
            data.get("water_volume", 0)
        )

        timestamp = utc_timestamp()

        fields = {
            "temperature": temperature,
            "humidity": humidity,
            "soil_moisture": soil_moisture,
            "light": light,
            "water_flow": water_flow,
            "water_volume": water_volume
        }

        point = {
            "measurement": "sensor_telemetry",
            "tags": {
                "zone_id": "1",
                "device": esp32_id
            },
            "time": timestamp,
            "fields": fields
        }

        save_influx_point(point)

        payload = {
            "zone_id": "1",
            "esp32_id": esp32_id,
            "timestamp": timestamp,
            "sensors": fields
        }

        publish_to_cloud(
            CLOUD_TELEMETRY_TOPIC,
            payload
        )

        logger.info("Node1 telemetry processed.")

    except Exception:

        logger.exception("Node1 telemetry error.")


# ============================================================
# 9. NODE2 TELEMETRY
# ESP32_NODE2 -> ZONE 2
# ============================================================

def forward_node2_telemetry(msg):

    try:

        data = json.loads(
            msg.payload.decode("utf-8")
        )

        esp32_id = data.get(
            "esp32_id",
            "ESP32_NODE2"
        )

        if esp32_id != "ESP32_NODE2":
            raise ValueError("Invalid Node2 identity.")

        temperature = validate_sensor_value(
            data.get("temperature", data.get("temp"))
        )

        humidity = validate_sensor_value(
            data.get("humidity", data.get("hum"))
        )

        soil_moisture = validate_sensor_value(
            data.get(
                "soil_2",
                data.get("soil_1", data.get("soil_moisture"))
            )
        )

        light = validate_sensor_value(
            data.get("light", data.get("lux"))
        )

        water_flow = validate_sensor_value(
            data.get("water_flow", 0)
        )

        water_volume = validate_sensor_value(
            data.get("water_volume", 0)
        )

        timestamp = utc_timestamp()

        fields = {
            "temperature": temperature,
            "humidity": humidity,
            "soil_moisture": soil_moisture,
            "light": light,
            "water_flow": water_flow,
            "water_volume": water_volume
        }

        point = {
            "measurement": "sensor_telemetry",
            "tags": {
                "zone_id": "2",
                "device": esp32_id
            },
            "time": timestamp,
            "fields": fields
        }

        save_influx_point(point)

        payload = {
            "zone_id": "2",
            "esp32_id": esp32_id,
            "timestamp": timestamp,
            "sensors": fields
        }

        publish_to_cloud(
            CLOUD_TELEMETRY_TOPIC,
            payload
        )

        logger.info("Node2 telemetry processed.")

    except Exception:

        logger.exception("Node2 telemetry error.")


# ============================================================
# 10. NODE3 TANK STATUS
# ESP32_NODE3 -> FARM
#
# 0 = EMPTY
# 1 = AVAILABLE
# ============================================================

def forward_node3_telemetry(msg):

    try:

        data = json.loads(
            msg.payload.decode("utf-8")
        )

        if not isinstance(data, dict):
            raise ValueError("Invalid Node3 telemetry payload.")

        esp32_id = data.get(
            "esp32_id",
            "ESP32_NODE3"
        )

        if esp32_id != "ESP32_NODE3":
            raise ValueError("Invalid Node3 identity.")

        tank_status = validate_tank_status(
            data.get("tank_status")
        )

        # ESP32 timestamp is only used for debugging.
        device_timestamp = data.get("timestamp")

        # BBB is the authoritative time source.
        timestamp = utc_timestamp()

        if device_timestamp:
            logger.info(
                "Device timestamp: %s | BBB received timestamp: %s",
                device_timestamp,
                timestamp
            )

        status_text = (
            "EMPTY" if tank_status == 0 else "AVAILABLE"
        )

        latest = {
            "esp32_id": esp32_id,
            "tank_status": tank_status,
            "status": status_text,
            "timestamp": timestamp
        }

        atomic_write_json(
            TANK_STATE_FILE,
            latest
        )

        point = {
            "measurement": "farm_telemetry",
            "tags": {
                "device": esp32_id
            },
            "time": timestamp,
            "fields": {
                "tank_status": tank_status
            }
        }

        save_influx_point(point)

        payload = {
            "esp32_id": esp32_id,
            "timestamp": timestamp,
            "sensors": {
                "tank_status": tank_status
            }
        }

        publish_to_cloud(
            CLOUD_TELEMETRY_TOPIC,
            payload
        )

        logger.info(
            "Node3 tank status: %s (%s)",
            tank_status,
            status_text
        )

    except Exception:

        logger.exception("Node3 telemetry error.")


# ============================================================
# 11. NODE3 HEARTBEAT
# ============================================================

def handle_node3_heartbeat(msg):

    try:

        data = json.loads(
            msg.payload.decode("utf-8")
        )

        esp32_id = data.get("esp32_id")
        status = data.get("status")

        if esp32_id != "ESP32_NODE3":
            return

        device_timestamp = data.get("timestamp")

        # BBB is the authoritative time source.
        timestamp = utc_timestamp()

        if device_timestamp:
            logger.info(
                "Device timestamp: %s | BBB received timestamp: %s",
                device_timestamp,
                timestamp
            )

        heartbeat = read_json(
            HEARTBEAT_STATE_FILE,
            {}
        )

        heartbeat[esp32_id] = {
            "status": status,
            "online": status == "online",
            "timestamp": timestamp
        }

        atomic_write_json(
            HEARTBEAT_STATE_FILE,
            heartbeat
        )

        point = {
            "measurement": "device_heartbeat",
            "tags": {
                "device": esp32_id
            },
            "time": timestamp,
            "fields": {
                "online": status == "online",
                "status": str(status)
            }
        }

        save_influx_point(point)

        logger.info(
            "Node3 heartbeat: %s",
            status
        )

    except Exception:

        logger.exception("Node3 heartbeat error.")


# ============================================================
# 12. ACTUATOR FEEDBACK
# ESP32 -> BBB
# ============================================================

def forward_actuator_state(msg):

    try:

        data = json.loads(
            msg.payload.decode("utf-8")
        )

        if not isinstance(data, dict):
            raise ValueError("Invalid actuator state payload.")

        esp32_id = data.get("esp32_id")
        actuator = data.get("actuator")

        value = validate_actuator_value(
            data.get("value")
        )

        # ESP32 timestamp is only used for debugging.
        device_timestamp = data.get("timestamp")

        # BBB is the authoritative time source.
        timestamp = utc_timestamp()

        if device_timestamp:
            logger.info(
                "Device timestamp: %s | BBB received timestamp: %s",
                device_timestamp,
                timestamp
            )

        allowed = {
            "ESP32_NODE1": ["pump1"],
            "ESP32_NODE2": ["pump1"],
            "ESP32_NODE3": [],
            "ESP32_NODE4": ["fan", "light"]
        }

        if esp32_id not in allowed:
            raise ValueError("Unknown ESP32.")

        if actuator not in allowed[esp32_id]:
            raise ValueError("Invalid actuator assignment.")

        command_id = validate_command_id(
            data.get("command_id")
        )

        # Save actuator history.
        history = {
            "esp32_id": esp32_id,
            "actuator": actuator,
            "value": value,
            "timestamp": timestamp,
            "command_id": command_id
        }

        append_jsonl(
            ACTUATOR_HISTORY_FILE,
            history
        )

        # Save latest actuator state.
        latest = read_json(
            ACTUATOR_STATE_FILE,
            {}
        )

        if esp32_id not in latest:
            latest[esp32_id] = {}

        latest[esp32_id][actuator] = {
            "value": value,
            "timestamp": timestamp,
            "command_id": command_id
        }

        atomic_write_json(
            ACTUATOR_STATE_FILE,
            latest
        )

        # Update pump state only from feedback.
        if actuator == "pump1":

            pump_state = read_json(
                PUMP_STATE_FILE,
                {}
            )

            if esp32_id not in pump_state:
                pump_state[esp32_id] = {}

            pump_state[esp32_id]["pump1"] = value

            atomic_write_json(
                PUMP_STATE_FILE,
                pump_state
            )

        # Save actuator state to InfluxDB.
        fields = {
            "value": value
        }

        if command_id is not None:
            fields["command_id"] = command_id

        point = {
            "measurement": "actuator_state",
            "tags": {
                "device": esp32_id,
                "actuator": actuator
            },
            "time": timestamp,
            "fields": fields
        }

        save_influx_point(point)

        # Forward corrected feedback to Cloud.
        payload = {
            "esp32_id": esp32_id,
            "actuator": actuator,
            "value": value,
            "timestamp": timestamp
        }

        if command_id is not None:
            payload["command_id"] = command_id

        publish_to_cloud(
            CLOUD_ACTUATOR_STATE_TOPIC,
            payload
        )

        logger.info(
            "Actuator feedback saved: %s / %s = %s",
            esp32_id,
            actuator,
            value
        )

    except Exception:

        logger.exception("Actuator feedback error.")


# ============================================================
# 13. CLOUD MQTT CALLBACKS
# ============================================================

def on_cloud_connect(client, userdata, flags, rc):

    global cloud_connected

    if rc == 0:

        cloud_connected = True

        logger.info("Connected to EMQX Cloud.")

        cloud_event.set()

    else:

        cloud_connected = False

        logger.error(
            "EMQX connection failed: %s",
            rc
        )


def on_cloud_disconnect(client, userdata, rc):

    global cloud_connected

    cloud_connected = False

    logger.warning(
        "Disconnected from EMQX Cloud: %s",
        rc
    )


def connect_cloud():

    global cloud_client

    try:

        if not CLOUD_PASSWORD:
            raise RuntimeError("Missing EMQX_PASSWORD.")

        cloud_client = mqtt.Client(
            client_id=CLOUD_CLIENT_ID,
            clean_session=True
        )

        cloud_client.username_pw_set(
            CLOUD_USERNAME,
            CLOUD_PASSWORD
        )

        cloud_client.tls_set()

        cloud_client.on_connect = on_cloud_connect
        cloud_client.on_disconnect = on_cloud_disconnect

        cloud_client.reconnect_delay_set(
            min_delay=1,
            max_delay=30
        )

        cloud_client.connect_async(
            CLOUD_HOST,
            CLOUD_PORT,
            keepalive=60
        )

        cloud_client.loop_start()

        logger.info("Cloud MQTT connection started.")

        return True

    except Exception:

        logger.exception("Cloud MQTT initialization failed.")

        cloud_client = None

        return False


# ============================================================
# 14. LOCAL MQTT CALLBACKS
# ============================================================

def on_local_connect(client, userdata, flags, rc):

    if rc == 0:

        logger.info("Connected to local Mosquitto.")

        topics = [
            TOPIC_SUB_NODE1,
            TOPIC_SUB_NODE2,
            TOPIC_SUB_NODE3,
            TOPIC_SUB_NODE3_HEARTBEAT,
            TOPIC_SUB_ACTUATOR_STATE
        ]

        for topic in topics:

            client.subscribe(
                topic,
                qos=MQTT_QOS
            )

            logger.info(
                "Subscribed: %s",
                topic
            )

    else:

        logger.error(
            "Local MQTT connection failed: %s",
            rc
        )


def on_local_disconnect(client, userdata, rc):

    logger.warning(
        "Local MQTT disconnected: %s",
        rc
    )


def on_local_message(client, userdata, msg):

    logger.info(
        "Received local MQTT: %s",
        msg.topic
    )

    if msg.topic == TOPIC_SUB_NODE1:

        forward_node1_telemetry(msg)

    elif msg.topic == TOPIC_SUB_NODE2:

        forward_node2_telemetry(msg)

    elif msg.topic == TOPIC_SUB_NODE3:

        forward_node3_telemetry(msg)

    elif msg.topic == TOPIC_SUB_NODE3_HEARTBEAT:

        handle_node3_heartbeat(msg)

    elif msg.topic.endswith("/actuator_state"):

        forward_actuator_state(msg)

    else:

        logger.warning(
            "Unknown topic: %s",
            msg.topic
        )


# ============================================================
# 15. MAIN
# ============================================================

def main():

    global local_client

    initialize_storage()
    setup_logging()

    logger.info("=" * 60)
    logger.info("BBB MQTT BRIDGE STARTING")
    logger.info("Storage: %s", SD_ROOT)
    logger.info("=" * 60)

    # Start InfluxDB.
    connect_influxdb()

    # Background recovery workers.
    threading.Thread(
        target=influx_worker,
        daemon=True
    ).start()

    threading.Thread(
        target=cloud_worker,
        daemon=True
    ).start()

    # Start Cloud MQTT.
    connect_cloud()

    # Start local MQTT.
    local_client = mqtt.Client(
        client_id="BBB_01_Local_Bridge",
        clean_session=True
    )

    local_client.on_connect = on_local_connect
    local_client.on_disconnect = on_local_disconnect
    local_client.on_message = on_local_message

    local_client.reconnect_delay_set(
        min_delay=1,
        max_delay=30
    )

    try:

        local_client.connect(
            LOCAL_MQTT_HOST,
            LOCAL_MQTT_PORT,
            keepalive=LOCAL_MQTT_KEEPALIVE
        )

        logger.info("Bridge is running.")

        local_client.loop_forever()

    except KeyboardInterrupt:

        logger.info("Bridge stopped by user.")

    except Exception:

        logger.exception("Bridge fatal error.")

    finally:

        if local_client is not None:
            local_client.disconnect()

        if cloud_client is not None:
            cloud_client.loop_stop()
            cloud_client.disconnect()

        if influx_client is not None:
            influx_client.close()

        logger.info("Bridge exited.")


if __name__ == "__main__":
    main()