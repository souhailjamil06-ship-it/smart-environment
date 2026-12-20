import json
import os
import random
import signal
import threading
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USER = os.getenv("MQTT_USER", "simulator")
MQTT_PASS = os.getenv("MQTT_PASS", "")
SIM_INTERVAL_SEC = max(1.0, float(os.getenv("SIM_INTERVAL_SEC", "3")))

stop_event = threading.Event()
connected_event = threading.Event()
lock = threading.Lock()

ROOMS = {
    "salle-a101": {
        "device_id": "esp32-a101",
        "base_temp": 23.0,
        "base_hum": 48.0,
        "base_co2": 520,
        "temperature": 23.0,
        "humidity": 48.0,
        "co2": 520.0,
        "actuator_state": "OFF",
        "anomaly": None,
    },
    "salle-b204": {
        "device_id": "esp32-b204",
        "base_temp": 22.5,
        "base_hum": 45.0,
        "base_co2": 580,
        "temperature": 22.5,
        "humidity": 45.0,
        "co2": 580.0,
        "actuator_state": "OFF",
        "anomaly": None,
    },
    "labo-c03": {
        "device_id": "esp32-c03",
        "base_temp": 21.8,
        "base_hum": 52.0,
        "base_co2": 490,
        "temperature": 21.8,
        "humidity": 52.0,
        "co2": 490.0,
        "actuator_state": "OFF",
        "anomaly": None,
    },
}


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def publish_state(client: mqtt.Client, room_id: str, device_id: str, state: str, source: str, reason: str) -> None:
    payload = {
        "room_id": room_id,
        "device_id": device_id,
        "actuator": "ventilation",
        "state": state,
        "source": source,
        "reason": reason,
        "ts": utc_now_iso(),
    }
    client.publish(f"smartenv/raw/{room_id}/state", json.dumps(payload), qos=1, retain=True)


def step_room(room: dict) -> dict:
    anomaly = room["anomaly"]
    vent_on = room["actuator_state"] == "ON"

    temp = room["temperature"]
    hum = room["humidity"]
    co2 = room["co2"]

    if vent_on:
        temp -= 0.75 + random.uniform(0.0, 0.25)
        hum -= 1.8 + random.uniform(0.0, 0.6)
        co2 -= 95 + random.uniform(0.0, 25.0)
        if anomaly in ("heat", "co2", "hum", "all"):
            temp += 0.15 if anomaly in ("heat", "all") else 0.0
            co2 += 20 if anomaly in ("co2", "all") else 0.0
    else:
        if anomaly in ("heat", "all"):
            temp += random.uniform(0.9, 1.5)
        else:
            temp += (room["base_temp"] - temp) * 0.12 + random.uniform(-0.25, 0.35)

        if anomaly in ("hum", "all"):
            hum += random.uniform(2.5, 4.5)
        else:
            hum += (room["base_hum"] - hum) * 0.12 + random.uniform(-0.8, 0.9)

        if anomaly in ("co2", "all"):
            co2 += random.uniform(90, 150)
        else:
            co2 += (room["base_co2"] - co2) * 0.10 + random.uniform(-15, 35)

    room["temperature"] = round(max(16.0, min(40.0, temp)), 2)
    room["humidity"] = round(max(25.0, min(95.0, hum)), 2)
    room["co2"] = round(max(380.0, min(2500.0, co2)), 1)

    return {
        "room_id": None,
        "device_id": room["device_id"],
        "temperature": room["temperature"],
        "humidity": room["humidity"],
        "co2": int(round(room["co2"])),
        "actuator_state": room["actuator_state"],
        "ts": utc_now_iso(),
    }


def on_connect(client: mqtt.Client, userdata, flags, reason_code, properties) -> None:
    if reason_code == 0:
        print("[simulator] Connecté au broker Mosquitto", flush=True)
        client.subscribe("smartenv/raw/+/cmd", qos=1)
        client.subscribe("smartenv/raw/+/sim", qos=1)
        connected_event.set()
    else:
        print(f"[simulator] Échec de connexion MQTT: {reason_code}", flush=True)


def on_disconnect(client: mqtt.Client, userdata, disconnect_flags, reason_code, properties) -> None:
    connected_event.clear()
    if not stop_event.is_set():
        print(f"[simulator] Déconnecté du broker ({reason_code}), reconnexion...", flush=True)


def on_message(client: mqtt.Client, userdata, msg: mqtt.MQTTMessage) -> None:
    try:
        parts = msg.topic.split("/")
        if len(parts) != 4:
            return
        room_id, channel = parts[2], parts[3]
        if room_id not in ROOMS:
            return

        data = json.loads(msg.payload.decode("utf-8"))
        if not isinstance(data, dict):
            return

        if channel == "cmd":
            cmd = data.get("command")
            if cmd not in ("ON", "OFF"):
                return
            source = str(data.get("source", "unknown"))
            reason = str(data.get("reason", "commande reçue"))
            with lock:
                ROOMS[room_id]["actuator_state"] = cmd
                device_id = ROOMS[room_id]["device_id"]
            print(f"[simulator] {room_id} ventilation -> {cmd} ({source}: {reason})", flush=True)
            publish_state(client, room_id, device_id, cmd, source, reason)

        elif channel == "sim":
            action = data.get("action")
            if action == "anomaly":
                anomaly_type = data.get("type", "heat")
                if anomaly_type not in ("heat", "co2", "hum", "all"):
                    return
                with lock:
                    ROOMS[room_id]["anomaly"] = anomaly_type
                print(f"[simulator] Anomalie '{anomaly_type}' activée sur {room_id}", flush=True)
            elif action == "normal":
                with lock:
                    ROOMS[room_id]["anomaly"] = None
                print(f"[simulator] Retour normal demandé sur {room_id}", flush=True)
            elif action == "bad_payload":
                with lock:
                    device_id = ROOMS[room_id]["device_id"]
                corrupt = {
                    "room_id": room_id,
                    "device_id": device_id,
                    "temperature": 999.0,
                    "humidity": -50.0,
                    "co2": 99999,
                    "ts": utc_now_iso(),
                }
                client.publish(f"smartenv/raw/{room_id}/telemetry", json.dumps(corrupt), qos=1)
                print(f"[simulator] Trame aberrante injectée sur {room_id}", flush=True)
    except Exception as exc:
        print(f"[simulator] Message ignoré sur {msg.topic}: {exc}", flush=True)


def handle_signal(signum, frame) -> None:
    print("[simulator] Arrêt demandé...", flush=True)
    stop_event.set()


def main() -> None:
    if not MQTT_PASS:
        raise SystemExit("[simulator] MQTT_PASS est vide : vérifie .env et docker-compose.yml")

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="smartenv-simulator")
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
            print(f"[simulator] En attente de Mosquitto ({MQTT_HOST}:{MQTT_PORT}): {exc}", flush=True)
            stop_event.wait(2)

    client.loop_start()
    if connected_event.wait(timeout=10):
        with lock:
            initial = [(rid, r["device_id"], r["actuator_state"]) for rid, r in ROOMS.items()]
        for rid, dev_id, state in initial:
            publish_state(client, rid, dev_id, state, "simulator-init", "état initial")

    while not stop_event.is_set():
        if connected_event.is_set():
            batch = []
            with lock:
                for room_id, room in ROOMS.items():
                    payload = step_room(room)
                    payload["room_id"] = room_id
                    batch.append((room_id, payload))

            for room_id, payload in batch:
                client.publish(f"smartenv/raw/{room_id}/telemetry", json.dumps(payload), qos=1)
                print(
                    f"[simulator] {room_id} | T={payload['temperature']}C "
                    f"H={payload['humidity']}% CO2={payload['co2']}ppm vent={payload['actuator_state']}",
                    flush=True,
                )
        stop_event.wait(SIM_INTERVAL_SEC)

    client.loop_stop()
    client.disconnect()


if __name__ == "__main__":
    main()
