import json
import math
import os
import signal
import threading
import time
from collections import deque
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USER = os.getenv("MQTT_USER", "gateway")
MQTT_PASS = os.getenv("MQTT_PASS", "")
WINDOW_SIZE = max(1, int(os.getenv("WINDOW_SIZE", "5")))

ALLOWED_ROOMS = {"salle-a101", "salle-b204", "labo-c03"}

DEFAULT_THRESHOLDS = {
    "temp_warn": 26.0,
    "temp_crit": 29.0,
    "hum_warn": 65.0,
    "hum_crit": 75.0,
    "co2_warn": 900,
    "co2_crit": 1200,
    "temp_recover": 24.5,
    "hum_recover": 60.0,
    "co2_recover": 750,
}

stop_event = threading.Event()
lock = threading.Lock()

STATE = {
    room_id: {
        "history": deque(maxlen=WINDOW_SIZE),
        "mode": "AUTO",
        "actuator_state": "OFF",
        "status": "normal",
        "thresholds": dict(DEFAULT_THRESHOLDS),
        "last_cmd_ts": 0.0,
    }
    for room_id in ALLOWED_ROOMS
}


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def is_valid_number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def publish_error(client: mqtt.Client, room_id: str | None, reason: str, raw_payload: bytes) -> None:
    preview = raw_payload.decode("utf-8", errors="replace")[:200]
    error = {
        "room_id": room_id,
        "error_type": "validation_error",
        "reason": reason,
        "raw_preview": preview,
        "ts": utc_now_iso(),
    }
    client.publish("smartenv/edge/errors", json.dumps(error), qos=1)
    print(f"[gateway] REJET ({room_id}): {reason}", flush=True)


def evaluate_status(temp: float, hum: float, co2: int, th: dict) -> str:
    if temp >= th["temp_crit"] or hum >= th["hum_crit"] or co2 >= th["co2_crit"]:
        return "critique"
    if temp >= th["temp_warn"] or hum >= th["hum_warn"] or co2 >= th["co2_warn"]:
        return "attention"
    return "normal"


def build_crit_reason(temp: float, hum: float, co2: int, th: dict) -> str:
    reasons = []
    if temp >= th["temp_crit"]:
        reasons.append(f"Température critique ({temp:.1f}°C)")
    if co2 >= th["co2_crit"]:
        reasons.append(f"CO2 critique ({co2} ppm)")
    if hum >= th["hum_crit"]:
        reasons.append(f"Humidité critique ({hum:.1f}%)")
    return " + ".join(reasons)


def on_connect(client: mqtt.Client, userdata, flags, reason_code, properties) -> None:
    if reason_code == 0:
        print("[gateway] Connecté au broker Mosquitto", flush=True)
        client.subscribe("smartenv/raw/+/telemetry", qos=1)
        client.subscribe("smartenv/raw/+/state", qos=1)
        client.subscribe("smartenv/platform/+/cmd", qos=1)
        client.subscribe("smartenv/platform/+/sim", qos=1)
    else:
        print(f"[gateway] Échec de connexion MQTT: {reason_code}", flush=True)


def on_disconnect(client: mqtt.Client, userdata, disconnect_flags, reason_code, properties) -> None:
    if not stop_event.is_set():
        print(f"[gateway] Déconnecté du broker ({reason_code}), reconnexion...", flush=True)


def handle_raw_telemetry(client: mqtt.Client, room_id: str, raw: bytes) -> None:
    if room_id not in ALLOWED_ROOMS:
        publish_error(client, room_id, "salle inconnue", raw)
        return

    try:
        data = json.loads(raw.decode("utf-8"))
    except Exception:
        publish_error(client, room_id, "JSON invalide", raw)
        return

    if not isinstance(data, dict):
        publish_error(client, room_id, "payload non-objet", raw)
        return

    for field in ("device_id", "temperature", "humidity", "co2"):
        if field not in data:
            publish_error(client, room_id, f"champ manquant: {field}", raw)
            return

    temp = data["temperature"]
    hum = data["humidity"]
    co2 = data["co2"]
    device_id = str(data["device_id"])

    if not (is_valid_number(temp) and is_valid_number(hum) and is_valid_number(co2)):
        publish_error(client, room_id, "types numériques invalides", raw)
        return

    temp = float(temp)
    hum = float(hum)
    co2_int = int(round(float(co2)))

    if not (-10.0 <= temp <= 60.0):
        publish_error(client, room_id, f"température hors bornes ({temp})", raw)
        return
    if not (0.0 <= hum <= 100.0):
        publish_error(client, room_id, f"humidité hors bornes ({hum})", raw)
        return
    if not (300 <= co2_int <= 5000):
        publish_error(client, room_id, f"CO2 hors bornes ({co2_int})", raw)
        return

    recorded_at = str(data.get("ts") or utc_now_iso())
    to_publish = []

    with lock:
        room = STATE[room_id]
        if data.get("actuator_state") in ("ON", "OFF"):
            room["actuator_state"] = data["actuator_state"]

        room["history"].append((temp, hum, co2_int))
        n = len(room["history"])
        temp_avg = round(sum(x[0] for x in room["history"]) / n, 2)
        hum_avg = round(sum(x[1] for x in room["history"]) / n, 2)
        co2_avg = round(sum(x[2] for x in room["history"]) / n, 1)

        th = room["thresholds"]
        status = evaluate_status(temp, hum, co2_int, th)
        room["status"] = status
        mode = room["mode"]
        actuator_state = room["actuator_state"]

        edge_payload = {
            "room_id": room_id,
            "device_id": device_id,
            "temperature": round(temp, 2),
            "humidity": round(hum, 2),
            "co2": co2_int,
            "temp_avg": temp_avg,
            "hum_avg": hum_avg,
            "co2_avg": co2_avg,
            "status": status,
            "mode": mode,
            "actuator_state": actuator_state,
            "recorded_at": recorded_at,
        }
        to_publish.append((f"smartenv/edge/{room_id}/telemetry", edge_payload, False))

        now = time.monotonic()
        if mode == "AUTO" and (now - room["last_cmd_ts"]) >= 2.0:
            if actuator_state == "OFF" and status == "critique":
                reason = build_crit_reason(temp, hum, co2_int, th)
                cmd_payload = {
                    "room_id": room_id,
                    "actuator": "ventilation",
                    "command": "ON",
                    "source": "edge-auto",
                    "reason": reason,
                    "ts": utc_now_iso(),
                }
                room["last_cmd_ts"] = now
                to_publish.append((f"smartenv/raw/{room_id}/cmd", cmd_payload, False))
            elif (
                actuator_state == "ON"
                and temp <= th["temp_recover"]
                and co2_int <= th["co2_recover"]
                and hum <= th["hum_recover"]
            ):
                cmd_payload = {
                    "room_id": room_id,
                    "actuator": "ventilation",
                    "command": "OFF",
                    "source": "edge-auto",
                    "reason": "Retour sous les seuils de récupération",
                    "ts": utc_now_iso(),
                }
                room["last_cmd_ts"] = now
                to_publish.append((f"smartenv/raw/{room_id}/cmd", cmd_payload, False))

    for topic, payload, retain in to_publish:
        client.publish(topic, json.dumps(payload), qos=1, retain=retain)
        if topic.endswith("/cmd"):
            print(f"[gateway] AUTO {room_id} -> {payload['command']} ({payload['reason']})", flush=True)


def handle_raw_state(client: mqtt.Client, room_id: str, raw: bytes) -> None:
    if room_id not in ALLOWED_ROOMS:
        publish_error(client, room_id, "salle inconnue (state)", raw)
        return
    try:
        data = json.loads(raw.decode("utf-8"))
    except Exception:
        publish_error(client, room_id, "JSON state invalide", raw)
        return
    if not isinstance(data, dict) or data.get("state") not in ("ON", "OFF"):
        publish_error(client, room_id, "champ state invalide", raw)
        return

    with lock:
        STATE[room_id]["actuator_state"] = data["state"]
        data["mode"] = STATE[room_id]["mode"]
    client.publish(f"smartenv/edge/{room_id}/state", json.dumps(data), qos=1, retain=True)
    print(f"[gateway] STATE {room_id} -> {data['state']} (mode={data['mode']})", flush=True)


def handle_platform_cmd(client: mqtt.Client, room_id: str, raw: bytes) -> None:
    if room_id not in ALLOWED_ROOMS:
        return
    try:
        data = json.loads(raw.decode("utf-8"))
    except Exception:
        return
    if not isinstance(data, dict):
        return

    to_publish = []
    with lock:
        room = STATE[room_id]
        if data.get("mode") in ("AUTO", "MANUAL"):
            room["mode"] = data["mode"]
            state_sync = {
                "room_id": room_id,
                "actuator": "ventilation",
                "state": room["actuator_state"],
                "mode": room["mode"],
                "source": str(data.get("source", "platform")),
                "reason": f"Mode changé en {room['mode']}",
                "ts": utc_now_iso(),
            }
            to_publish.append((f"smartenv/edge/{room_id}/state", state_sync, True))

        if isinstance(data.get("thresholds"), dict):
            for key, val in data["thresholds"].items():
                if key in room["thresholds"] and is_valid_number(val):
                    room["thresholds"][key] = float(val)

        if data.get("command") in ("ON", "OFF"):
            cmd_payload = {
                "room_id": room_id,
                "actuator": "ventilation",
                "command": data["command"],
                "source": str(data.get("source", "dashboard")),
                "reason": str(data.get("reason", "commande manuelle")),
                "ts": utc_now_iso(),
            }
            to_publish.append((f"smartenv/raw/{room_id}/cmd", cmd_payload, False))

    for topic, payload, retain in to_publish:
        client.publish(topic, json.dumps(payload), qos=1, retain=retain)


def handle_platform_sim(client: mqtt.Client, room_id: str, raw: bytes) -> None:
    if room_id not in ALLOWED_ROOMS:
        return
    try:
        data = json.loads(raw.decode("utf-8"))
    except Exception:
        return
    if not isinstance(data, dict):
        return
    client.publish(f"smartenv/raw/{room_id}/sim", json.dumps(data), qos=1)
    print(f"[gateway] Relai sim vers {room_id}: {data}", flush=True)


def on_message(client: mqtt.Client, userdata, msg: mqtt.MQTTMessage) -> None:
    try:
        parts = msg.topic.split("/")
        if len(parts) != 4:
            return
        zone, room_id, channel = parts[1], parts[2], parts[3]

        if zone == "raw" and channel == "telemetry":
            handle_raw_telemetry(client, room_id, msg.payload)
        elif zone == "raw" and channel == "state":
            handle_raw_state(client, room_id, msg.payload)
        elif zone == "platform" and channel == "cmd":
            handle_platform_cmd(client, room_id, msg.payload)
        elif zone == "platform" and channel == "sim":
            handle_platform_sim(client, room_id, msg.payload)
    except Exception as exc:
        print(f"[gateway] Erreur traitement {msg.topic}: {exc}", flush=True)


def handle_signal(signum, frame) -> None:
    print("[gateway] Arrêt demandé...", flush=True)
    stop_event.set()


def main() -> None:
    if not MQTT_PASS:
        raise SystemExit("[gateway] MQTT_PASS est vide : vérifie .env et docker-compose.yml")

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="smartenv-gateway")
    client.username_pw_set(MQTT_USER, MQTT_PASS)
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    while not stop_event.is_set():
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            break
        except Exception as exc:
            print(f"[gateway] En attente de Mosquitto ({MQTT_HOST}:{MQTT_PORT}): {exc}", flush=True)
            stop_event.wait(2)

    client.loop_start()
    while not stop_event.is_set():
        stop_event.wait(1)

    client.loop_stop()
    client.disconnect()


if __name__ == "__main__":
    main()
