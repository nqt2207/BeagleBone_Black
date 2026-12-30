#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import json
import ssl
import time
import math
import logging
import threading

from datetime import datetime, timezone

import paho.mqtt.client as mqtt


# =========================================================
# 1. PATHS
# =========================================================

CONFIG_FILE = "/mnt/sdcard/config/control_config.json"
MODE_FILE = "/mnt/sdcard/control/actuator_modes.json"
LOG_FILE = "/mnt/sdcard/logs/controller.log"


# =========================================================
# 2. LOGGING
# =========================================================

if not os.path.isdir("/mnt/sdcard/logs"):
    os.makedirs("/mnt/sdcard/logs")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger("BBB_Controller")


# =========================================================
# 3. MQTT CONFIGURATION
# =========================================================

BROKER_HOST = "127.0.0.1"
BROKER_PORT = 1883
LOCAL_KEEPALIVE = 60

CLOUD_HOST = "iotagriculture.ap.vn"
CLOUD_PORT = 8883

CLOUD_USERNAME = os.getenv("EMQX_USERNAME", "bbb_01")
CLOUD_PASSWORD = "rWKDs4FJKJPTRSf"

BBB_ID = "BBB_01"

CLOUD_COMMAND_TOPIC = "iot/BBB_01/command"

# Backend subscribes to this topic for both normal ESP32 feedback
# and BBB actuator snapshots.
CLOUD_ACTUATOR_STATE_TOPIC = "iot/BBB_01/actuator_state"

HEARTBEAT_TOPIC = "greenhouse/BBB_01/heartbeat"

NODE1_TOPIC = "greenhouse/node1/telemetry"
NODE2_TOPIC = "greenhouse/node2/telemetry"
NODE3_TOPIC = "greenhouse/node3/telemetry"
NODE4_TOPIC = "greenhouse/node4/telemetry"

NODE3_HEARTBEAT_TOPIC = "greenhouse/ESP32_NODE3/heartbeat"

ACTUATOR_STATE_TOPIC = "greenhouse/+/actuator_state"

DEVICE_ACTUATORS = {
    "ESP32_NODE1": ["pump1"],
    "ESP32_NODE2": ["pump1"],
    "ESP32_NODE3": [],
    "ESP32_NODE4": ["fan", "light"]
}


# =========================================================
# 4. GLOBAL STATE
# =========================================================

local_connected = False
cloud_connected = False

state_lock = threading.RLock()

CONFIG = {}
config_mtime = 0

actuator_modes = {}

sensor_data = {}

actual_states = {}
desired_states = {}

command_times = {}
state_change_times = {}

pump_runtime_start = {}
pump_last_off_time = {}
pump_flow_check_start = {}

alarm_states = {}

tank_status = None
tank_received_at = 0.0
node3_heartbeat_at = 0.0

auto_blocked = {}

last_control_time = 0.0


# =========================================================
# 5. DEVICE MAPPING
# =========================================================

PUMP_DEVICES = [
    "ESP32_NODE1",
    "ESP32_NODE2"
]

ZONE_DEVICES = {
    "ESP32_NODE1": 1,
    "ESP32_NODE2": 2
}

FARM_DEVICE = "ESP32_NODE4"


# =========================================================
# 6. TIME FUNCTIONS
# =========================================================

def utc_timestamp():
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def monotonic_now():
    return time.monotonic()


def actuator_key(esp32_id, actuator):
    return "{}:{}".format(esp32_id, actuator)


def parse_number(value):

    if isinstance(value, bool):
        return None

    try:
        result = float(value)

        if not math.isfinite(result):
            return None

        return result

    except (TypeError, ValueError):
        return None


def normalize_status(value):

    if isinstance(value, bool):
        return 1 if value else 0

    if isinstance(value, (int, float)):

        if value == 1:
            return 1

        if value == 0:
            return 0

    if isinstance(value, str):

        value = value.strip().lower()

        if value in ("on", "true", "1"):
            return 1

        if value in ("off", "false", "0"):
            return 0

    return None


def validate_command_id(value):

    if value is None:
        return None

    if isinstance(value, bool):
        return None

    if not isinstance(value, int):
        return None

    if value <= 0:
        return None

    return value


# =========================================================
# 7. CONFIGURATION
# =========================================================

def load_config():

    global CONFIG
    global config_mtime

    try:

        with open(CONFIG_FILE, "r") as f:
            new_config = json.load(f)

        if not isinstance(new_config, dict):
            raise ValueError("Invalid config format")

        required = [
            "system",
            "global_safety",
            "tank",
            "pumps",
            "fan",
            "light",
            "actuator_modes",
            "storage",
            "alarms"
        ]

        for section in required:

            if section not in new_config:
                raise ValueError(
                    "Missing config section: {}".format(section)
                )

        CONFIG = new_config
        config_mtime = os.path.getmtime(CONFIG_FILE)

        logger.info(
            "Configuration loaded: version=%s",
            CONFIG.get("config_version")
        )

        return True

    except Exception:

        logger.exception("Cannot load control_config.json")

        return False


def reload_config_if_changed():

    global config_mtime

    try:

        current_mtime = os.path.getmtime(CONFIG_FILE)

        if current_mtime != config_mtime:

            logger.info("Configuration file changed. Reloading.")

            load_config()

    except Exception:

        logger.exception("Cannot check config modification time.")


def cfg(*keys, **kwargs):

    default = kwargs.get("default")

    value = CONFIG

    try:

        for key in keys:
            value = value[key]

        return value

    except (KeyError, TypeError):

        return default


# =========================================================
# 8. INITIALIZE ACTUATORS
# =========================================================

def initialize_states():

    for esp32_id, actuators in DEVICE_ACTUATORS.items():

        for actuator in actuators:

            key = actuator_key(esp32_id, actuator)

            actuator_modes[key] = {
                "mode": "AUTO",
                "manual_state": None,
                "safety_latched": False,
                "safety_reason": None,
                "updated_at": utc_timestamp()
            }

            actual_states[key] = None
            desired_states[key] = None

            command_times[key] = 0.0
            state_change_times[key] = 0.0

            auto_blocked[key] = False
            alarm_states[key] = None

            if actuator == "pump1":

                pump_runtime_start[key] = None
                pump_last_off_time[key] = monotonic_now()
                pump_flow_check_start[key] = None


# =========================================================
# 9. MODE STORAGE
# =========================================================

def save_modes():

    try:

        directory = os.path.dirname(MODE_FILE)

        if not os.path.isdir(directory):
            os.makedirs(directory)

        temp_file = MODE_FILE + ".tmp"

        with open(temp_file, "w") as f:

            json.dump(
                actuator_modes,
                f,
                indent=4
            )

            f.flush()
            os.fsync(f.fileno())

        os.replace(temp_file, MODE_FILE)

    except Exception:

        logger.exception("Cannot save actuator modes.")


def load_modes():

    initialize_states()

    if not os.path.isfile(MODE_FILE):

        save_modes()

        return

    try:

        with open(MODE_FILE, "r") as f:
            saved = json.load(f)

        for key in actuator_modes:

            old = saved.get(key)

            if not isinstance(old, dict):
                continue

            mode = old.get("mode", "AUTO")

            if mode not in ("AUTO", "MANUAL"):
                mode = "AUTO"

            manual_state = normalize_status(
                old.get("manual_state")
            )

            # Không phục hồi MANUAL ON sau reboot.
            if mode == "MANUAL" and manual_state == 1:

                mode = "AUTO"
                manual_state = None

                logger.warning(
                    "%s reset to AUTO after restart.",
                    key
                )

            actuator_modes[key] = {
                "mode": mode,
                "manual_state": manual_state,
                "safety_latched": False,
                "safety_reason": None,
                "updated_at": utc_timestamp()
            }

        save_modes()

        logger.info("Actuator modes restored.")

    except Exception:

        logger.exception("Invalid mode storage. Resetting modes.")

        initialize_states()
        save_modes()


# =========================================================
# 10. SENSOR DATA HELPERS
# =========================================================

def sensor_is_fresh(esp32_id, timeout=None):

    data = sensor_data.get(esp32_id)

    if not data:
        return False

    if timeout is None:

        timeout = cfg(
            "global_safety",
            "max_sensor_data_age_seconds",
            default=30
        )

    age = monotonic_now() - data.get("_received_at", 0)

    return age <= float(timeout)


def get_sensor(esp32_id, sensor_name):

    data = sensor_data.get(esp32_id)

    if not data:
        return None

    return parse_number(data.get(sensor_name))


def get_fresh_sensor(esp32_id, sensor_name, timeout=None):

    if not sensor_is_fresh(esp32_id, timeout):
        return None

    return get_sensor(esp32_id, sensor_name)


def valid_sensor_range(value, valid_range):

    if value is None:
        return False

    if not isinstance(valid_range, list):
        return False

    if len(valid_range) != 2:
        return False

    return (
        float(valid_range[0])
        <= value
        <= float(valid_range[1])
    )


def update_sensor_data(esp32_id, data):

    normalized = {}

    aliases = {
        "temperature": ["temperature", "temp"],
        "humidity": ["humidity", "hum"],
        "soil_moisture": [
            "soil_moisture",
            "soil_1",
            "soil_2"
        ],
        "light": ["light", "lux"],
        "water_flow": ["water_flow", "flow"],
        "water_volume": ["water_volume", "volume"]
    }

    for standard_name, possible_names in aliases.items():

        for name in possible_names:

            if name in data:

                value = parse_number(data.get(name))

                if value is not None:
                    normalized[standard_name] = value

                break

    if esp32_id == "ESP32_NODE1":

        if "soil_1" in data:

            normalized["soil_moisture"] = parse_number(
                data.get("soil_1")
            )

    elif esp32_id == "ESP32_NODE2":

        if "soil_2" in data:

            normalized["soil_moisture"] = parse_number(
                data.get("soil_2")
            )

    normalized["_received_at"] = monotonic_now()

    with state_lock:

        old = sensor_data.get(esp32_id, {})
        old.update(normalized)
        old["_received_at"] = monotonic_now()

        sensor_data[esp32_id] = old


# =========================================================
# 11. TANK SAFETY
# =========================================================

def node3_alive():

    if node3_heartbeat_at <= 0:
        return False

    timeout = cfg(
        "tank",
        "heartbeat_timeout_seconds",
        default=60
    )

    return (
        monotonic_now() - node3_heartbeat_at
        <= float(timeout)
    )


def tank_is_fresh():

    if tank_received_at <= 0:
        return False

    timeout = cfg(
        "tank",
        "tank_data_timeout_seconds",
        default=30
    )

    return (
        monotonic_now() - tank_received_at
        <= float(timeout)
    )


def pump_tank_safety():

    if not cfg("tank", "enabled", default=True):
        return True, None

    if not node3_alive():
        return False, "TANK_HEARTBEAT_LOST"

    if not tank_is_fresh():
        return False, "TANK_DATA_STALE"

    if tank_status is None:
        return False, "TANK_STATUS_UNKNOWN"

    required = cfg(
        "tank",
        "required_status_for_pump",
        default=1
    )

    if tank_status != required:
        return False, "TANK_EMPTY"

    return True, None


# =========================================================
# 12. ZONE NODE SAFETY
# =========================================================

def zone_node_safety(esp32_id):

    timeout = cfg(
        "global_safety",
        "device_heartbeat_timeout_seconds",
        default=60
    )

    if not sensor_is_fresh(esp32_id, timeout):
        return False, "ZONE_NODE_OFFLINE_OR_STALE"

    return True, None


# =========================================================
# 13. PUBLISH ACTUATOR COMMAND
# =========================================================

def publish_command(
    client,
    esp32_id,
    actuator,
    state,
    action,
    mode,
    reason=None,
    command_id=None,
    force=False
):

    if not local_connected:

        logger.warning(
            "Local MQTT disconnected. Cannot command actuator."
        )

        return False

    key = actuator_key(esp32_id, actuator)

    if not force and desired_states.get(key) == state:
        return True

    payload = {
        "esp32_id": esp32_id,
        "actuator": actuator,
        "state": int(state),
        "action": action,
        "mode": mode,
        "timestamp": utc_timestamp()
    }

    if reason:
        payload["reason"] = reason

    if command_id is not None:
        payload["command_id"] = command_id

    topic = "greenhouse/{}/command".format(esp32_id)

    try:

        result = client.publish(
            topic,
            json.dumps(payload),
            qos=1,
            retain=False
        )

        if result.rc != mqtt.MQTT_ERR_SUCCESS:

            logger.error(
                "Publish failed: %s",
                result.rc
            )

            return False

        desired_states[key] = int(state)
        command_times[key] = monotonic_now()

        logger.info(
            "COMMAND -> %s | %s",
            topic,
            payload
        )

        return True

    except Exception:

        logger.exception("Cannot publish actuator command.")

        return False


# =========================================================
# 14. MODE TRANSITIONS
# =========================================================

def switch_to_auto(
    esp32_id,
    actuator,
    reason=None,
    safety=False
):

    key = actuator_key(esp32_id, actuator)

    with state_lock:

        current = actuator_modes[key]

        current["mode"] = "AUTO"
        current["manual_state"] = None
        current["updated_at"] = utc_timestamp()

        if safety:

            current["safety_latched"] = True
            current["safety_reason"] = reason

        else:

            current["safety_latched"] = False
            current["safety_reason"] = None

        save_modes()

    logger.warning(
        "%s -> AUTO | safety=%s | reason=%s",
        key,
        safety,
        reason
    )


def safety_force_off(
    client,
    esp32_id,
    actuator,
    reason,
    auto_after_trip=True
):

    key = actuator_key(esp32_id, actuator)

    with state_lock:

        current = actuator_modes[key]

        if auto_after_trip:

            current["mode"] = "AUTO"
            current["manual_state"] = None

        current["safety_latched"] = True
        current["safety_reason"] = reason
        current["updated_at"] = utc_timestamp()

        save_modes()

        resulting_mode = current["mode"]

    publish_command(
        client,
        esp32_id,
        actuator,
        0,
        "SAFETY_OVERRIDE",
        "AUTO" if auto_after_trip else resulting_mode,
        reason,
        force=True
    )

    logger.error(
        "SAFETY OVERRIDE: %s OFF | %s",
        key,
        reason
    )


# =========================================================
# 15. PUMP SAFETY CHECKS
# =========================================================

def pump_safety_check(esp32_id):

    allowed, reason = pump_tank_safety()

    if not allowed:
        return False, reason

    allowed, reason = zone_node_safety(esp32_id)

    if not allowed:
        return False, reason

    return True, None


# =========================================================
# 16. PUMP FLOW AND RUNTIME
# =========================================================

def pump_actual_on(key):
    return actual_states.get(key) == 1


def pump_actual_off(key):
    return actual_states.get(key) == 0


def pump_runtime_check(client, esp32_id):

    key = actuator_key(esp32_id, "pump1")

    config = cfg(
        "pumps",
        "runtime_limits",
        default={}
    )

    max_runtime = config.get(
        "max_continuous_runtime_seconds"
    )

    if (
        max_runtime is not None
        and pump_runtime_start.get(key) is not None
        and pump_actual_on(key)
    ):

        runtime = (
            monotonic_now()
            - pump_runtime_start[key]
        )

        if runtime >= float(max_runtime):

            safety_force_off(
                client,
                esp32_id,
                "pump1",
                "PUMP_MAX_RUNTIME_EXCEEDED"
            )

            alarm_states[key] = "MAX_RUNTIME"

            return False

    if not pump_actual_on(key):

        pump_flow_check_start[key] = None

        return True

    if pump_flow_check_start.get(key) is None:

        pump_flow_check_start[key] = monotonic_now()

        return True

    timeout = float(
        config.get(
            "flow_detection_timeout_seconds",
            10
        )
    )

    elapsed = (
        monotonic_now()
        - pump_flow_check_start[key]
    )

    if elapsed < timeout:
        return True

    flow_required = config.get(
        "flow_sensor_required",
        True
    )

    if not flow_required:
        return True

    if not sensor_is_fresh(esp32_id):
        return True

    flow = get_sensor(
        esp32_id,
        "water_flow"
    )

    if flow is None:

        safety_force_off(
            client,
            esp32_id,
            "pump1",
            "FLOW_SENSOR_INVALID"
        )

        alarm_states[key] = "FLOW_SENSOR_INVALID"

        return False

    minimum_flow = config.get(
        "minimum_expected_flow_lpm"
    )

    if minimum_flow is None:
        return True

    if flow < float(minimum_flow):

        safety_force_off(
            client,
            esp32_id,
            "pump1",
            "PUMP_NO_FLOW"
        )

        alarm_states[key] = "PUMP_NO_FLOW"

        return False

    return True


def update_pump_runtime(key):

    if pump_actual_on(key):

        if pump_runtime_start.get(key) is None:
            pump_runtime_start[key] = monotonic_now()

        pump_last_off_time[key] = None

    elif pump_actual_off(key):

        if pump_runtime_start.get(key) is not None:

            pump_runtime_start[key] = None
            pump_last_off_time[key] = monotonic_now()
            pump_flow_check_start[key] = None


# =========================================================
# 17. PUMP AUTO
# =========================================================

def pump_auto_control(client, esp32_id):

    key = actuator_key(esp32_id, "pump1")

    pump_config = cfg(
        "pumps",
        "nodes",
        esp32_id,
        default={}
    )

    if not cfg("pumps", "enabled", default=True):
        return

    if not pump_config.get("auto_enabled", False):

        if desired_states.get(key) != 0:

            publish_command(
                client,
                esp32_id,
                "pump1",
                0,
                "AUTO",
                "AUTO",
                "PUMP_AUTO_DISABLED"
            )

        auto_blocked[key] = True

        return

    soil_config = cfg(
        "pumps",
        "soil_moisture",
        default={}
    )

    if soil_config.get("auto_lock_until_calibrated", True):

        if soil_config.get("calibration_required", True):

            auto_blocked[key] = True

            logger.warning(
                "%s AUTO locked: soil calibration required.",
                key
            )

            publish_command(
                client,
                esp32_id,
                "pump1",
                0,
                "AUTO",
                "AUTO",
                "SOIL_CALIBRATION_REQUIRED"
            )

            return

    if soil_config.get("unit") != "percent":

        auto_blocked[key] = True

        publish_command(
            client,
            esp32_id,
            "pump1",
            0,
            "AUTO",
            "AUTO",
            "SOIL_UNIT_NOT_PERCENT"
        )

        return

    allowed, reason = pump_safety_check(esp32_id)

    if not allowed:

        if actual_states.get(key) == 1:

            safety_force_off(
                client,
                esp32_id,
                "pump1",
                reason
            )

        else:

            publish_command(
                client,
                esp32_id,
                "pump1",
                0,
                "AUTO",
                "AUTO",
                reason
            )

        auto_blocked[key] = True

        return

    soil = get_fresh_sensor(
        esp32_id,
        pump_config.get(
            "soil_sensor",
            "soil_moisture"
        )
    )

    valid_range = soil_config.get(
        "valid_range",
        [0, 100]
    )

    if not valid_sensor_range(soil, valid_range):

        auto_blocked[key] = True
        alarm_states[key] = "SOIL_SENSOR_INVALID"

        if actual_states.get(key) == 1:

            safety_force_off(
                client,
                esp32_id,
                "pump1",
                "SOIL_SENSOR_INVALID"
            )

        else:

            publish_command(
                client,
                esp32_id,
                "pump1",
                0,
                "AUTO",
                "AUTO",
                "SOIL_SENSOR_INVALID"
            )

        return

    auto_blocked[key] = False

    on_threshold = float(
        soil_config.get(
            "turn_on_at_or_below",
            35
        )
    )

    off_threshold = float(
        soil_config.get(
            "turn_off_at_or_above",
            50
        )
    )

    if off_threshold <= on_threshold:

        logger.error(
            "Invalid soil hysteresis configuration."
        )

        return

    min_off = float(
        cfg(
            "pumps",
            "runtime_limits",
            "minimum_off_time_seconds",
            default=120
        )
    )

    last_off = pump_last_off_time.get(key)

    if (
        actual_states.get(key) == 0
        and last_off is not None
        and monotonic_now() - last_off < min_off
    ):

        return

    current = actual_states.get(key)

    if current is None:
        return

    if current == 0 and soil <= on_threshold:

        publish_command(
            client,
            esp32_id,
            "pump1",
            1,
            "AUTO",
            "AUTO"
        )

    elif current == 1 and soil >= off_threshold:

        publish_command(
            client,
            esp32_id,
            "pump1",
            0,
            "AUTO",
            "AUTO"
        )


# =========================================================
# 18. FAN SENSOR
# =========================================================

def get_farm_temperature():

    temperatures = []

    for esp32_id in ("ESP32_NODE1", "ESP32_NODE2"):

        temp_config = cfg(
            "fan",
            "temperature",
            default={}
        )

        timeout = temp_config.get(
            "stale_data_timeout_seconds",
            30
        )

        temp = get_fresh_sensor(
            esp32_id,
            "temperature",
            timeout
        )

        if valid_sensor_range(
            temp,
            temp_config.get(
                "valid_range",
                [-10, 80]
            )
        ):

            temperatures.append(temp)

    if not temperatures:
        return None

    return max(temperatures)


# =========================================================
# 19. ACTUATOR MINIMUM TIME
# =========================================================

def can_change_state(
    key,
    target,
    minimum_on,
    minimum_off
):

    current = actual_states.get(key)

    if current is None:
        return False

    if current == target:
        return False

    changed_at = state_change_times.get(key, 0)

    if changed_at <= 0:
        return True

    elapsed = monotonic_now() - changed_at

    if current == 1 and elapsed < minimum_on:
        return False

    if current == 0 and elapsed < minimum_off:
        return False

    return True


# =========================================================
# 20. FAN AUTO
# =========================================================

def fan_auto_control(client):

    esp32_id = FARM_DEVICE
    actuator = "fan"

    key = actuator_key(esp32_id, actuator)

    config = cfg("fan", default={})

    if not config.get("enabled", True):
        return

    if not config.get("auto_enabled", True):
        return

    temp_config = config.get(
        "temperature",
        {}
    )

    temperature = get_farm_temperature()

    if temperature is None:

        auto_blocked[key] = True
        alarm_states[key] = "FAN_TEMPERATURE_INVALID"

        logger.warning(
            "Fan AUTO disabled: temperature unavailable."
        )

        return

    auto_blocked[key] = False

    emergency = float(
        temp_config.get(
            "emergency_on_at_or_above",
            38
        )
    )

    turn_on = float(
        temp_config.get(
            "turn_on_at_or_above",
            32
        )
    )

    turn_off = float(
        temp_config.get(
            "turn_off_at_or_below",
            28
        )
    )

    if turn_off >= turn_on:

        logger.error(
            "Invalid fan hysteresis configuration."
        )

        return

    current = actual_states.get(key)

    if current is None:
        return

    if temperature >= emergency:

        if current != 1:

            publish_command(
                client,
                esp32_id,
                actuator,
                1,
                "AUTO",
                "AUTO",
                "FAN_EMERGENCY_TEMPERATURE",
                force=True
            )

        return

    runtime = config.get(
        "runtime_limits",
        {}
    )

    minimum_on = float(
        runtime.get(
            "minimum_on_time_seconds",
            120
        )
    )

    minimum_off = float(
        runtime.get(
            "minimum_off_time_seconds",
            180
        )
    )

    if current == 0 and temperature >= turn_on:

        if can_change_state(
            key,
            1,
            minimum_on,
            minimum_off
        ):

            publish_command(
                client,
                esp32_id,
                actuator,
                1,
                "AUTO",
                "AUTO"
            )

    elif current == 1 and temperature <= turn_off:

        if can_change_state(
            key,
            0,
            minimum_on,
            minimum_off
        ):

            publish_command(
                client,
                esp32_id,
                actuator,
                0,
                "AUTO",
                "AUTO"
            )

    humidity_config = config.get(
        "humidity",
        {}
    )

    if humidity_config.get("enabled", False):

        logger.warning(
            "Fan humidity control requires a defined humidity source."
        )


# =========================================================
# 21. LIGHT AUTO
# =========================================================

def is_inside_light_schedule():

    schedule = cfg(
        "light",
        "schedule",
        default={}
    )

    if not schedule.get("enabled", False):
        return True

    start = schedule.get(
        "start_time",
        "06:00"
    )

    end = schedule.get(
        "end_time",
        "18:00"
    )

    try:

        now = time.localtime()

        current_minutes = now.tm_hour * 60 + now.tm_min

        start_hour, start_minute = [
            int(x) for x in start.split(":")
        ]

        end_hour, end_minute = [
            int(x) for x in end.split(":")
        ]

        start_minutes = start_hour * 60 + start_minute
        end_minutes = end_hour * 60 + end_minute

        if start_minutes <= end_minutes:

            return (
                start_minutes
                <= current_minutes
                < end_minutes
            )

        return (
            current_minutes >= start_minutes
            or current_minutes < end_minutes
        )

    except Exception:

        logger.exception("Invalid light schedule.")

        return False


def get_farm_light():

    values = []

    for esp32_id in ("ESP32_NODE1", "ESP32_NODE2"):

        # Sử dụng thời gian hợp lệ mặc định
        # từ global_safety.max_sensor_data_age_seconds.
        value = get_fresh_sensor(
            esp32_id,
            "light"
        )

        valid_range = cfg(
            "light",
            "valid_range",
            default=[0, 200000]
        )

        if valid_sensor_range(value, valid_range):
            values.append(value)

    if not values:
        return None

    # Lấy mức ánh sáng thấp nhất trong hai zone.
    return sum(values) / len(values)

def light_auto_control(client):

    esp32_id = FARM_DEVICE
    actuator = "light"

    key = actuator_key(esp32_id, actuator)

    config = cfg("light", default={})

    if not config.get("enabled", True):
        return

    if not config.get("auto_enabled", True):
        return

    lux = get_farm_light()

    if not valid_sensor_range(
        lux,
        config.get(
            "valid_range",
            [0, 200000]
        )
    ):

        auto_blocked[key] = True
        alarm_states[key] = "LIGHT_SENSOR_INVALID"

        publish_command(
            client,
            esp32_id,
            actuator,
            0,
            "SAFETY_OVERRIDE",
            "AUTO",
            "LIGHT_SENSOR_INVALID",
            force=True
        )

        return

    auto_blocked[key] = False

    inside_schedule = is_inside_light_schedule()

    current = actual_states.get(key)

    if current is None:
        return

    if not inside_schedule:

        outside_action = cfg(
            "light",
            "schedule",
            "outside_schedule_action",
            default="OFF"
        )

        if outside_action == "OFF" and current != 0:

            publish_command(
                client,
                esp32_id,
                actuator,
                0,
                "AUTO",
                "AUTO",
                "OUTSIDE_LIGHT_SCHEDULE",
                force=True
            )

        return

    turn_on = float(
        config.get(
            "turn_on_at_or_below",
            25
        )
    )

    turn_off = float(
        config.get(
            "turn_off_at_or_above",
            55
        )
    )

    if turn_off <= turn_on:

        logger.error(
            "Invalid light hysteresis configuration."
        )

        return

    if current == 0 and lux <= turn_on:

        publish_command(
            client,
            esp32_id,
            actuator,
            1,
            "AUTO",
            "AUTO"
        )

    elif current == 1 and lux >= turn_off:

        publish_command(
            client,
            esp32_id,
            actuator,
            0,
            "AUTO",
            "AUTO"
        )


# =========================================================
# 22. MANUAL SAFETY
# =========================================================

def manual_pump_command(client, esp32_id, value):

    if value == 0:
        return True, None

    allowed, reason = pump_safety_check(esp32_id)

    if not allowed:
        return False, reason

    return True, None


# =========================================================
# 23. CLOUD COMMAND HANDLER
# =========================================================

def forward_command(client, data):

    if not isinstance(data, dict):
        logger.warning("Invalid command payload.")
        return

    esp32_id = data.get("esp32_id")
    actuator = data.get("actuator")

    if esp32_id not in DEVICE_ACTUATORS:

        logger.warning(
            "Unknown device: %s",
            esp32_id
        )

        return

    if actuator not in DEVICE_ACTUATORS[esp32_id]:

        logger.warning(
            "Invalid actuator: %s for %s",
            actuator,
            esp32_id
        )

        return

    key = actuator_key(
        esp32_id,
        actuator
    )

    action = data.get("action")
    mode = data.get("mode")

    raw_command_id = data.get("command_id")

    command_id = validate_command_id(raw_command_id)

    if raw_command_id is not None and command_id is None:

        logger.warning(
            "Invalid command_id: %r",
            raw_command_id
        )

        return

    # -----------------------------------------------------
    # RETURN TO AUTO
    # -----------------------------------------------------

    if action == "RETURN_TO_AUTO":

        if mode != "AUTO":

            logger.warning(
                "RETURN_TO_AUTO rejected: mode must be AUTO."
            )

            return

        # Chuyển mode trước.
        # Không gửi OFF mặc định xuống ESP32.
        switch_to_auto(
            esp32_id,
            actuator
        )

        logger.info(
            "%s: RETURN_TO_AUTO received. "
            "Executing AUTO algorithm.",
            key
        )

        # Chạy thuật toán ngay lập tức.
        if actuator == "pump1":

            pump_auto_control(
                client,
                esp32_id
            )

        elif actuator == "fan":

            fan_auto_control(client)

        elif actuator == "light":

            light_auto_control(client)

        logger.info(
            "%s: AUTO algorithm execution completed.",
            key
        )

        return

    # -----------------------------------------------------
    # MANUAL SET STATE
    # -----------------------------------------------------

    if action != "SET_STATE":

        logger.warning(
            "Unsupported or missing action: %r",
            action
        )

        return

    if mode != "MANUAL":

        logger.warning(
            "SET_STATE rejected: mode must be MANUAL."
        )

        return

    value = normalize_status(
        data.get("state")
    )

    if value is None:

        logger.warning(
            "Invalid actuator state: %r",
            data.get("state")
        )

        return

    # -----------------------------------------------------
    # PUMP SAFETY
    # -----------------------------------------------------

    if actuator == "pump1":

        allowed, reason = manual_pump_command(
            client,
            esp32_id,
            value
        )

        if not allowed:

            logger.error(
                "MANUAL command rejected: %s | %s",
                key,
                reason
            )

            safety_force_off(
                client,
                esp32_id,
                actuator,
                reason,
                auto_after_trip=True
            )

            return

    # -----------------------------------------------------
    # UPDATE MANUAL MODE
    # -----------------------------------------------------

    with state_lock:

        current = actuator_modes[key]

        previous = dict(current)

        current["mode"] = "MANUAL"
        current["manual_state"] = value
        current["safety_latched"] = False
        current["safety_reason"] = None
        current["updated_at"] = utc_timestamp()

        save_modes()

        # Gửi lệnh xuống ESP32.
        sent = publish_command(
            client,
            esp32_id,
            actuator,
            value,
            "SET_STATE",
            "MANUAL",
            command_id=command_id,
            force=True
        )

        # Nếu MQTT publish thất bại,
        # khôi phục mode trước đó.
        if not sent:

            actuator_modes[key] = previous

            save_modes()

            logger.error(
                "%s: MANUAL command failed. "
                "Previous mode restored.",
                key
            )

            return

    logger.info(
        "%s -> MANUAL | state=%s | command_id=%s",
        key,
        value,
        command_id
    )
# =========================================================
# 24. TANK TELEMETRY
# =========================================================

def on_tank_message(client, userdata, msg):

    global tank_status
    global tank_received_at

    try:

        data = json.loads(
            msg.payload.decode("utf-8")
        )

        if not isinstance(data, dict):
            return

        if data.get("esp32_id") != "ESP32_NODE3":
            return

        value = data.get("tank_status")

        if isinstance(value, bool) or value not in (0, 1):

            logger.warning(
                "Invalid tank_status: %r",
                value
            )

            return

        with state_lock:

            old = tank_status

            tank_status = int(value)
            tank_received_at = monotonic_now()

        logger.info(
            "Tank status: %s",
            "EMPTY" if value == 0 else "AVAILABLE"
        )

        if value == 0:

            for esp32_id in PUMP_DEVICES:

                key = actuator_key(
                    esp32_id,
                    "pump1"
                )

                manual_on = (
                    actuator_modes[key]["mode"] == "MANUAL"
                    and actuator_modes[key]["manual_state"] == 1
                )

                pump_on = actual_states.get(key) == 1

                if manual_on or pump_on:

                    safety_force_off(
                        client,
                        esp32_id,
                        "pump1",
                        "TANK_EMPTY"
                    )

        if old == 0 and value == 1:

            logger.info(
                "Tank available again. AUTO will reevaluate."
            )

    except Exception:

        logger.exception(
            "Tank telemetry processing failed."
        )


# =========================================================
# 25. NODE HEARTBEAT
# =========================================================

def on_node3_heartbeat(client, userdata, msg):

    global node3_heartbeat_at

    try:

        data = json.loads(
            msg.payload.decode("utf-8")
        )

        if not isinstance(data, dict):
            return

        status = str(
            data.get("status", "online")
        ).lower()

        if status in ("online", "alive", "1", "true"):

            node3_heartbeat_at = monotonic_now()

    except Exception:

        logger.warning(
            "Invalid Node3 heartbeat."
        )


# =========================================================
# 26. SENSOR TELEMETRY
# =========================================================

def on_sensor_message(client, userdata, msg):

    topic_to_device = {
        NODE1_TOPIC: "ESP32_NODE1",
        NODE2_TOPIC: "ESP32_NODE2",
        NODE3_TOPIC: "ESP32_NODE3",
        NODE4_TOPIC: "ESP32_NODE4"
    }

    esp32_id = topic_to_device.get(msg.topic)

    if esp32_id is None:
        return

    try:

        data = json.loads(
            msg.payload.decode("utf-8")
        )

        if not isinstance(data, dict):
            return

        if esp32_id in (
            "ESP32_NODE1",
            "ESP32_NODE2",
            "ESP32_NODE4"
        ):

            update_sensor_data(
                esp32_id,
                data
            )

        elif esp32_id == "ESP32_NODE3":

            on_tank_message(
                client,
                userdata,
                msg
            )

    except Exception:

        logger.exception(
            "Sensor telemetry error: %s",
            msg.topic
        )


# =========================================================
# 27. ACTUATOR FEEDBACK FROM ESP32
# =========================================================

def on_actuator_state(client, userdata, msg):

    try:

        data = json.loads(
            msg.payload.decode("utf-8")
        )

        if not isinstance(data, dict):
            return

        esp32_id = data.get("esp32_id")
        actuator = data.get("actuator")

        value = normalize_status(
            data.get("value")
        )

        if esp32_id not in DEVICE_ACTUATORS:
            return

        if actuator not in DEVICE_ACTUATORS[esp32_id]:
            return

        if value is None:
            return

        key = actuator_key(
            esp32_id,
            actuator
        )

        with state_lock:

            old_value = actual_states.get(key)

            actual_states[key] = value

            if old_value != value:

                state_change_times[key] = monotonic_now()

        logger.info(
            "ACTUATOR FEEDBACK: %s = %s",
            key,
            value
        )

        if actuator == "pump1":

            update_pump_runtime(key)

            if value == 1:

                allowed, reason = pump_safety_check(
                    esp32_id
                )

                if not allowed:

                    safety_force_off(
                        client,
                        esp32_id,
                        actuator,
                        reason
                    )

    except Exception:

        logger.exception(
            "Actuator feedback error."
        )


# =========================================================
# 28. BUILD ACTUATOR SNAPSHOT
# =========================================================

def build_actuator_snapshot(request_id):

    """
    Lấy trạng thái hiện tại của tất cả actuator do BBB quản lý.

    Snapshot không gửi lệnh điều khiển và không thay đổi mode.
    Giá trị None được giữ nguyên thành JSON null.
    """

    actuators = []

    with state_lock:

        for esp32_id, actuator_names in DEVICE_ACTUATORS.items():

            for actuator in actuator_names:

                key = actuator_key(
                    esp32_id,
                    actuator
                )

                mode_info = actuator_modes.get(
                    key,
                    {}
                )

                mode = mode_info.get(
                    "mode",
                    "AUTO"
                )

                desired = desired_states.get(key)
                actual = actual_states.get(key)

                reason = (
                    mode_info.get("safety_reason")
                    or alarm_states.get(key)
                )

                # Không chuyển None thành 0.
                if desired not in (0, 1):
                    desired = None

                if actual not in (0, 1):
                    actual = None

                actuators.append({
                    "esp32_id": esp32_id,
                    "actuator": actuator,
                    "mode": mode,
                    "desired_state": desired,
                    "actual_state": actual,
                    "reason": reason,
                    "timestamp": mode_info.get(
                        "updated_at",
                        utc_timestamp()
                    )
                })

    return {
        "action": "ACTUATOR_STATES",
        "request_id": request_id,
        "bbb_id": BBB_ID,
        "actuators": actuators,
        "timestamp": utc_timestamp()
    }


# =========================================================
# 29. PUBLISH ACTUATOR SNAPSHOT TO BACKEND
# =========================================================

def publish_actuator_snapshot(client, request_id):

    if not cloud_connected:

        logger.warning(
            "Cannot publish actuator snapshot: cloud disconnected."
        )

        return False

    if not isinstance(request_id, str) or not request_id.strip():

        logger.warning(
            "Invalid snapshot request_id."
        )

        return False

    try:

        payload = build_actuator_snapshot(
            request_id
        )

        result = client.publish(
            CLOUD_ACTUATOR_STATE_TOPIC,
            json.dumps(payload),
            qos=1,
            retain=False
        )

        if result.rc != mqtt.MQTT_ERR_SUCCESS:

            logger.error(
                "Snapshot publish failed: rc=%s",
                result.rc
            )

            return False

        logger.info(
            "ACTUATOR SNAPSHOT -> %s | request_id=%s | count=%s",
            CLOUD_ACTUATOR_STATE_TOPIC,
            request_id,
            len(payload["actuators"])
        )

        logger.info(
            "Snapshot payload: %s",
            json.dumps(payload)
        )

        return True

    except Exception:

        logger.exception(
            "Cannot publish actuator snapshot."
        )

        return False


# =========================================================
# 30. CHECK PUMP SAFETY PERIODICALLY
# =========================================================

def periodic_pump_safety(client):

    for esp32_id in PUMP_DEVICES:

        key = actuator_key(
            esp32_id,
            "pump1"
        )

        allowed, reason = pump_safety_check(
            esp32_id
        )

        manual_on = (
            actuator_modes[key]["mode"] == "MANUAL"
            and actuator_modes[key]["manual_state"] == 1
        )

        actual_on = actual_states.get(key) == 1

        if not allowed:

            if manual_on or actual_on:

                safety_force_off(
                    client,
                    esp32_id,
                    "pump1",
                    reason
                )

            else:

                if desired_states.get(key) != 0:

                    publish_command(
                        client,
                        esp32_id,
                        "pump1",
                        0,
                        "SAFETY_OVERRIDE",
                        "AUTO",
                        reason
                    )

            continue

        if actual_on:

            pump_runtime_check(
                client,
                esp32_id
            )


# =========================================================
# 31. CHECK FEEDBACK TIMEOUT
# =========================================================

def check_feedback_timeout(client):

    timeout = float(
        cfg(
            "actuator_modes",
            "feedback_timeout_seconds",
            default=15
        )
    )

    for key, sent_at in list(command_times.items()):

        if sent_at <= 0:
            continue

        if monotonic_now() - sent_at <= timeout:
            continue

        desired = desired_states.get(key)
        actual = actual_states.get(key)

        if desired is None or actual == desired:
            continue

        logger.error(
            "ACTUATOR FEEDBACK TIMEOUT: %s",
            key
        )

        alarm_states[key] = "ACTUATOR_FEEDBACK_TIMEOUT"

        esp32_id, actuator = key.split(":", 1)

        if actuator == "pump1" and desired == 1:

            safety_force_off(
                client,
                esp32_id,
                actuator,
                "ACTUATOR_FEEDBACK_TIMEOUT"
            )

        command_times[key] = 0.0


# =========================================================
# 32. AUTO DISPATCHER
# =========================================================

def run_auto_control(client):

    for esp32_id, actuators in DEVICE_ACTUATORS.items():

        for actuator in actuators:

            key = actuator_key(
                esp32_id,
                actuator
            )

            mode = actuator_modes[key]["mode"]

            if mode != "AUTO":
                continue

            if actuator_modes[key].get("safety_latched"):
                pass

            if actuator == "pump1":

                pump_auto_control(
                    client,
                    esp32_id
                )

            elif actuator == "fan":

                fan_auto_control(client)

            elif actuator == "light":

                light_auto_control(client)


# =========================================================
# 33. MQTT CALLBACKS
# =========================================================

def on_local_connect(client, userdata, flags, rc):

    global local_connected

    if rc != 0:

        local_connected = False

        logger.error(
            "Local MQTT connection failed: %s",
            rc
        )

        return

    local_connected = True

    logger.info(
        "Connected to local Mosquitto."
    )

    client.subscribe([
        (NODE1_TOPIC, 1),
        (NODE2_TOPIC, 1),
        (NODE3_TOPIC, 1),
        (NODE4_TOPIC, 1),
        (NODE3_HEARTBEAT_TOPIC, 1),
        (ACTUATOR_STATE_TOPIC, 1)
    ])

    logger.info(
        "Subscribed to sensor and actuator topics."
    )


def on_local_disconnect(client, userdata, rc):

    global local_connected

    local_connected = False

    logger.warning(
        "Local MQTT disconnected: %s",
        rc
    )


def on_cloud_connect(client, userdata, flags, rc):

    global cloud_connected

    if rc != 0:

        cloud_connected = False

        logger.error(
            "Cloud connection failed: %s",
            rc
        )

        return

    cloud_connected = True

    logger.info(
        "Connected to EMQX Cloud."
    )

    client.subscribe(
        CLOUD_COMMAND_TOPIC,
        qos=1
    )

    logger.info(
        "Subscribed to cloud command topic: %s",
        CLOUD_COMMAND_TOPIC
    )


def on_cloud_disconnect(client, userdata, rc):

    global cloud_connected

    cloud_connected = False

    logger.warning(
        "Cloud MQTT disconnected: %s",
        rc
    )


def on_cloud_message(client, userdata, msg):

    try:

        data = json.loads(
            msg.payload.decode("utf-8")
        )

        if not isinstance(data, dict):
            return

        logger.info(
            "CLOUD MESSAGE: %s",
            data
        )

        action = data.get("action")

        # -------------------------------------------------
        # BACKEND REQUESTS CURRENT ACTUATOR SNAPSHOT
        # -------------------------------------------------

        if action == "GET_ACTUATOR_STATES":

            request_id = data.get("request_id")
            requested_bbb_id = data.get("bbb_id")

            if requested_bbb_id != BBB_ID:

                logger.warning(
                    "Snapshot request for another BBB: %s",
                    requested_bbb_id
                )

                return

            if (
                not isinstance(request_id, str)
                or not request_id.strip()
            ):

                logger.warning(
                    "Snapshot request has invalid request_id."
                )

                return

            logger.info(
                "Received actuator snapshot request: %s",
                request_id
            )

            publish_actuator_snapshot(
                client,
                request_id
            )

            return

        # -------------------------------------------------
        # NORMAL ACTUATOR COMMAND
        # -------------------------------------------------

        forward_command(
            userdata["local_client"],
            data
        )

    except Exception:

        logger.exception(
            "Cloud command processing failed."
        )


# =========================================================
# 34. MQTT CLIENT FACTORIES
# =========================================================

def create_local_client():

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION1,
        client_id="BBB_Local_Controller"
    )

    client.on_connect = on_local_connect
    client.on_disconnect = on_local_disconnect

    client.message_callback_add(
        NODE1_TOPIC,
        on_sensor_message
    )

    client.message_callback_add(
        NODE2_TOPIC,
        on_sensor_message
    )

    client.message_callback_add(
        NODE3_TOPIC,
        on_sensor_message
    )

    client.message_callback_add(
        NODE4_TOPIC,
        on_sensor_message
    )

    client.message_callback_add(
        NODE3_HEARTBEAT_TOPIC,
        on_node3_heartbeat
    )

    client.message_callback_add(
        ACTUATOR_STATE_TOPIC,
        on_actuator_state
    )

    client.reconnect_delay_set(
        min_delay=1,
        max_delay=30
    )

    return client


def create_cloud_client(local_client):

    if not CLOUD_PASSWORD:

        raise RuntimeError(
            "Missing EMQX_PASSWORD environment variable."
        )

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION1,
        client_id="BBB_01_Controller"
    )

    client.username_pw_set(
        CLOUD_USERNAME,
        CLOUD_PASSWORD
    )

    client.tls_set(
        cert_reqs=ssl.CERT_REQUIRED
    )

    client.user_data_set({
        "local_client": local_client
    })

    client.on_connect = on_cloud_connect
    client.on_disconnect = on_cloud_disconnect
    client.on_message = on_cloud_message

    client.reconnect_delay_set(
        min_delay=1,
        max_delay=30
    )

    return client


# =========================================================
# 35. BBB HEARTBEAT
# =========================================================

def publish_heartbeat(client):

    if not local_connected:
        return

    payload = {
        "bbb_id": BBB_ID,
        "status": "online",
        "timestamp": utc_timestamp()
    }

    try:

        client.publish(
            HEARTBEAT_TOPIC,
            json.dumps(payload),
            qos=1,
            retain=False
        )

    except Exception:

        logger.exception(
            "BBB heartbeat failed."
        )


# =========================================================
# 36. MAIN
# =========================================================

def main():

    global last_control_time

    local_client = None
    cloud_client = None

    if not load_config():

        raise RuntimeError(
            "Cannot start without valid control_config.json"
        )

    load_modes()

    local_client = create_local_client()

    cloud_client = create_cloud_client(
        local_client
    )

    try:

        logger.info(
            "Connecting local MQTT %s:%s",
            BROKER_HOST,
            BROKER_PORT
        )

        local_client.connect(
            BROKER_HOST,
            BROKER_PORT,
            keepalive=LOCAL_KEEPALIVE
        )

        local_client.loop_start()

        logger.info(
            "Connecting EMQX Cloud %s:%s",
            CLOUD_HOST,
            CLOUD_PORT
        )

        cloud_client.connect_async(
            CLOUD_HOST,
            CLOUD_PORT,
            keepalive=60
        )

        cloud_client.loop_start()

        logger.info(
            "BBB Controller started."
        )

        next_heartbeat = 0.0
        next_control = 0.0
        next_config_check = 0.0
        next_feedback_check = 0.0

        while True:

            now = monotonic_now()

            if now >= next_heartbeat:

                publish_heartbeat(local_client)

                next_heartbeat = now + 1.0

            if now >= next_config_check:

                reload_config_if_changed()

                next_config_check = now + 5.0

            if now >= next_control:

                if local_connected:

                    periodic_pump_safety(
                        local_client
                    )

                    run_auto_control(
                        local_client
                    )

                next_control = now + 1.0

            if now >= next_feedback_check:

                if local_connected:

                    check_feedback_timeout(
                        local_client
                    )

                next_feedback_check = now + 1.0

            time.sleep(0.1)

    except KeyboardInterrupt:

        logger.info(
            "Controller stopped."
        )

    except Exception:

        logger.exception(
            "Controller fatal error."
        )

    finally:

        if cloud_client is not None:

            try:
                cloud_client.disconnect()
                cloud_client.loop_stop()
            except Exception:
                pass

        if local_client is not None:

            try:
                local_client.disconnect()
                local_client.loop_stop()
            except Exception:
                pass

        logger.info(
            "Controller exited."
        )


if __name__ == "__main__":
    main()