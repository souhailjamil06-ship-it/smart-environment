import csv
import io
import json
import os
import threading
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal, Optional

import paho.mqtt.client as mqtt
import psycopg
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from psycopg.rows import dict_row
from pydantic import BaseModel, Field

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "db")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "smartenv")
POSTGRES_USER = os.getenv("POSTGRES_USER", "smartenv_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "")

MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USER = os.getenv("MQTT_USER", "platform")
MQTT_PASS = os.getenv("MQTT_PASS", "")

VALID_STATUSES = {"normal", "attention", "critique"}
STATIC_DIR = Path(__file__).parent / "static"

mqtt_connected = False
stop_event = threading.Event()
mqtt_client: Optional[mqtt.Client] = None


def get_conn():
    return psycopg.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        row_factory=dict_row,
        connect_timeout=5,
    )


def sync_rooms_to_gateway(client: mqtt.Client) -> None:
    try:
        with get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT room_id, mode, temp_warn, temp_crit, hum_warn, hum_crit,
                       co2_warn, co2_crit, temp_recover, co2_recover
                FROM rooms
                """
            )
            rows = cur.fetchall()
        for row in rows:
            payload = {
                "mode": row["mode"],
                "source": "backend-sync",
                "thresholds": {
                    "temp_warn": row["temp_warn"],
                    "temp_crit": row["temp_crit"],
                    "hum_warn": row["hum_warn"],
                    "hum_crit": row["hum_crit"],
                    "co2_warn": row["co2_warn"],
                    "co2_crit": row["co2_crit"],
                    "temp_recover": row["temp_recover"],
                    "co2_recover": row["co2_recover"],
                },
            }
            client.publish(f"smartenv/platform/{row['room_id']}/cmd", json.dumps(payload), qos=1)
        print(f"[backend] Configuration synchronisée vers gateway ({len(rows)} salles)", flush=True)
    except Exception as exc:
        print(f"[backend] Échec sync vers gateway: {exc}", flush=True)


def save_telemetry(room_id: str, data: dict) -> None:
    status = data.get("status", "normal")
    if status not in VALID_STATUSES:
        status = "normal"
    actuator_state = data.get("actuator_state")

    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT status FROM rooms WHERE room_id = %s", (room_id,))
        row = cur.fetchone()
        if not row:
            return
        prev_status = row["status"]

        cur.execute(
            """
            INSERT INTO measurements (
                room_id, device_id, temperature, humidity, co2,
                temp_avg, hum_avg, co2_avg, status, recorded_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                room_id,
                str(data["device_id"]),
                float(data["temperature"]),
                float(data["humidity"]),
                int(data["co2"]),
                float(data["temp_avg"]) if data.get("temp_avg") is not None else None,
                float(data["hum_avg"]) if data.get("hum_avg") is not None else None,
                float(data["co2_avg"]) if data.get("co2_avg") is not None else None,
                status,
                data["recorded_at"],
            ),
        )

        if actuator_state in ("ON", "OFF"):
            cur.execute(
                "UPDATE rooms SET status = %s, actuator_state = %s, updated_at = NOW() WHERE room_id = %s",
                (status, actuator_state, room_id),
            )
        else:
            cur.execute(
                "UPDATE rooms SET status = %s, updated_at = NOW() WHERE room_id = %s",
                (status, room_id),
            )

        if prev_status != status:
            severity = "critical" if status == "critique" else ("warning" if status == "attention" else "info")
            msg = (
                f"Statut {prev_status} -> {status} "
                f"(T={data['temperature']}°C, H={data['humidity']}%, CO2={data['co2']} ppm)"
            )
            cur.execute(
                "INSERT INTO events (room_id, severity, event_type, message) VALUES (%s, %s, %s, %s)",
                (room_id, severity, "status_change", msg),
            )


def save_state(room_id: str, data: dict, retained: bool) -> None:
    state = data.get("state")
    mode = data.get("mode")
    source = str(data.get("source", "unknown"))
    reason = str(data.get("reason", ""))
    actuator = str(data.get("actuator", "ventilation"))
    if state not in ("ON", "OFF"):
        return

    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT room_id FROM rooms WHERE room_id = %s", (room_id,))
        if not cur.fetchone():
            return

        if not retained and mode in ("AUTO", "MANUAL"):
            cur.execute(
                "UPDATE rooms SET actuator_state = %s, mode = %s, updated_at = NOW() WHERE room_id = %s",
                (state, mode, room_id),
            )
        else:
            cur.execute(
                "UPDATE rooms SET actuator_state = %s, updated_at = NOW() WHERE room_id = %s",
                (state, room_id),
            )

        if not retained and source not in ("simulator-init", "backend-sync"):
            if reason.startswith("Mode changé en "):
                cur.execute(
                    "INSERT INTO events (room_id, severity, event_type, message) VALUES (%s, %s, %s, %s)",
                    (room_id, "info", "mode_change", f"{reason} (source: {source})"),
                )
            else:
                cur.execute(
                    """
                    INSERT INTO commands (room_id, actuator, command, source, reason)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (room_id, actuator, state, source, reason or "changement d'état"),
                )
                cur.execute(
                    "INSERT INTO events (room_id, severity, event_type, message) VALUES (%s, %s, %s, %s)",
                    (room_id, "info", "actuator_state", f"Ventilation -> {state} ({source}: {reason})"),
                )


def save_error(data: dict) -> None:
    room_id = data.get("room_id")
    error_type = str(data.get("error_type", "validation_error"))
    reason = str(data.get("reason", "trame rejetée"))
    raw_preview = str(data.get("raw_preview", ""))
    message = f"{reason} | payload: {raw_preview}" if raw_preview else reason

    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO events (room_id, severity, event_type, message) VALUES (%s, %s, %s, %s)",
            (room_id, "warning", error_type, message),
        )


def on_connect(client: mqtt.Client, userdata, flags, reason_code, properties) -> None:
    global mqtt_connected
    if reason_code == 0:
        mqtt_connected = True
        print("[backend] Connecté au broker Mosquitto", flush=True)
        client.subscribe("smartenv/edge/+/telemetry", qos=1)
        client.subscribe("smartenv/edge/+/state", qos=1)
        client.subscribe("smartenv/edge/errors", qos=1)
        sync_rooms_to_gateway(client)
    else:
        mqtt_connected = False
        print(f"[backend] Échec connexion MQTT: {reason_code}", flush=True)


def on_disconnect(client: mqtt.Client, userdata, disconnect_flags, reason_code, properties) -> None:
    global mqtt_connected
    mqtt_connected = False
    if not stop_event.is_set():
        print(f"[backend] Déconnecté de Mosquitto ({reason_code}), reconnexion...", flush=True)


def on_message(client: mqtt.Client, userdata, msg: mqtt.MQTTMessage) -> None:
    try:
        data = json.loads(msg.payload.decode("utf-8"))
        if not isinstance(data, dict):
            return
        parts = msg.topic.split("/")
        if msg.topic == "smartenv/edge/errors":
            save_error(data)
        elif len(parts) == 4 and parts[1] == "edge":
            room_id, channel = parts[2], parts[3]
            if channel == "telemetry":
                save_telemetry(room_id, data)
            elif channel == "state":
                save_state(room_id, data, retained=bool(msg.retain))
    except Exception as exc:
        print(f"[backend] Erreur traitement {msg.topic}: {exc}", flush=True)


def start_mqtt_worker() -> mqtt.Client:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="smartenv-backend")
    client.username_pw_set(MQTT_USER, MQTT_PASS)
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    def connect_loop():
        while not stop_event.is_set():
            try:
                client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
                client.loop_start()
                return
            except Exception as exc:
                print(f"[backend] En attente de Mosquitto ({MQTT_HOST}:{MQTT_PORT}): {exc}", flush=True)
                stop_event.wait(2)

    threading.Thread(target=connect_loop, daemon=True).start()
    return client


@asynccontextmanager
async def lifespan(app: FastAPI):
    global mqtt_client
    stop_event.clear()
    mqtt_client = start_mqtt_worker()
    yield
    stop_event.set()
    if mqtt_client is not None:
        mqtt_client.loop_stop()
        mqtt_client.disconnect()


app = FastAPI(title="Smart Environment IoT API", version="1.0.0", lifespan=lifespan)

if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


class CommandRequest(BaseModel):
    command: Literal["ON", "OFF"]
    reason: str = Field(default="Commande manuelle dashboard", max_length=200)
    switch_to_manual: bool = True


class ModeRequest(BaseModel):
    mode: Literal["AUTO", "MANUAL"]


class ThresholdsRequest(BaseModel):
    temp_warn: Optional[float] = Field(default=None, ge=10, le=50)
    temp_crit: Optional[float] = Field(default=None, ge=10, le=55)
    hum_warn: Optional[float] = Field(default=None, ge=10, le=95)
    hum_crit: Optional[float] = Field(default=None, ge=15, le=100)
    co2_warn: Optional[int] = Field(default=None, ge=400, le=4000)
    co2_crit: Optional[int] = Field(default=None, ge=500, le=5000)
    temp_recover: Optional[float] = Field(default=None, ge=10, le=45)
    co2_recover: Optional[int] = Field(default=None, ge=350, le=3500)


class SimRequest(BaseModel):
    action: Literal["anomaly", "normal", "bad_payload"]
    type: Optional[Literal["heat", "co2", "hum", "all"]] = "heat"


def ensure_room_exists(room_id: str) -> dict:
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT * FROM rooms WHERE room_id = %s", (room_id,))
        room = cur.fetchone()
    if not room:
        raise HTTPException(status_code=404, detail=f"Salle inconnue: {room_id}")
    return room


def publish_platform(topic: str, payload: dict) -> None:
    if mqtt_client is None or not mqtt_connected:
        raise HTTPException(status_code=503, detail="Broker MQTT non connecté")
    info = mqtt_client.publish(topic, json.dumps(payload), qos=1)
    if info.rc != mqtt.MQTT_ERR_SUCCESS:
        raise HTTPException(status_code=503, detail=f"Échec publication MQTT (rc={info.rc})")


@app.get("/")
def root():
    index_file = STATIC_DIR / "index.html"
    if index_file.exists():
        return FileResponse(index_file)
    return {"service": "smartenv-backend", "status": "ok", "docs": "/docs"}


@app.get("/api/health")
def health():
    db_ok = False
    try:
        with get_conn() as conn, conn.cursor() as cur:
            cur.execute("SELECT 1")
            db_ok = True
    except Exception:
        db_ok = False
    return {"status": "ok" if (db_ok and mqtt_connected) else "degraded", "db": db_ok, "mqtt": mqtt_connected}


@app.get("/api/rooms")
def list_rooms():
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT r.*,
                   m.device_id, m.temperature, m.humidity, m.co2,
                   m.temp_avg, m.hum_avg, m.co2_avg, m.recorded_at AS last_recorded_at
            FROM rooms r
            LEFT JOIN LATERAL (
                SELECT device_id, temperature, humidity, co2, temp_avg, hum_avg, co2_avg, recorded_at
                FROM measurements
                WHERE room_id = r.room_id
                ORDER BY recorded_at DESC
                LIMIT 1
            ) m ON TRUE
            ORDER BY r.room_id
            """
        )
        return cur.fetchall()


@app.get("/api/rooms/{room_id}/measurements")
def room_measurements(room_id: str, limit: int = Query(default=40, ge=1, le=500)):
    ensure_room_exists(room_id)
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT id, room_id, device_id, temperature, humidity, co2,
                   temp_avg, hum_avg, co2_avg, status, recorded_at
            FROM measurements
            WHERE room_id = %s
            ORDER BY recorded_at DESC
            LIMIT %s
            """,
            (room_id, limit),
        )
        rows = cur.fetchall()
    rows.reverse()
    return rows


@app.get("/api/commands")
def list_commands(limit: int = Query(default=30, ge=1, le=200), room_id: Optional[str] = None):
    with get_conn() as conn, conn.cursor() as cur:
        if room_id:
            cur.execute(
                "SELECT * FROM commands WHERE room_id = %s ORDER BY created_at DESC LIMIT %s",
                (room_id, limit),
            )
        else:
            cur.execute("SELECT * FROM commands ORDER BY created_at DESC LIMIT %s", (limit,))
        return cur.fetchall()


@app.get("/api/events")
def list_events(limit: int = Query(default=30, ge=1, le=200), room_id: Optional[str] = None):
    with get_conn() as conn, conn.cursor() as cur:
        if room_id:
            cur.execute(
                "SELECT * FROM events WHERE room_id = %s ORDER BY created_at DESC LIMIT %s",
                (room_id, limit),
            )
        else:
            cur.execute("SELECT * FROM events ORDER BY created_at DESC LIMIT %s", (limit,))
        return cur.fetchall()


@app.post("/api/rooms/{room_id}/command")
def send_command(room_id: str, body: CommandRequest):
    ensure_room_exists(room_id)
    payload = {
        "command": body.command,
        "source": "dashboard",
        "reason": body.reason,
    }
    if body.switch_to_manual:
        payload["mode"] = "MANUAL"
    publish_platform(f"smartenv/platform/{room_id}/cmd", payload)
    return {"ok": True, "room_id": room_id, "sent": payload}


@app.post("/api/rooms/{room_id}/mode")
def set_mode(room_id: str, body: ModeRequest):
    ensure_room_exists(room_id)
    payload = {"mode": body.mode, "source": "dashboard"}
    publish_platform(f"smartenv/platform/{room_id}/cmd", payload)
    return {"ok": True, "room_id": room_id, "mode": body.mode}


@app.put("/api/rooms/{room_id}/thresholds")
def update_thresholds(room_id: str, body: ThresholdsRequest):
    current = ensure_room_exists(room_id)
    updates = body.model_dump(exclude_none=True)
    if not updates:
        raise HTTPException(status_code=400, detail="Aucun seuil fourni")

    merged = {**current, **updates}
    if not (merged["temp_recover"] < merged["temp_warn"] < merged["temp_crit"]):
        raise HTTPException(status_code=400, detail="Ordre invalide: temp_recover < temp_warn < temp_crit")
    if not (merged["co2_recover"] < merged["co2_warn"] < merged["co2_crit"]):
        raise HTTPException(status_code=400, detail="Ordre invalide: co2_recover < co2_warn < co2_crit")
    if not (merged["hum_warn"] < merged["hum_crit"]):
        raise HTTPException(status_code=400, detail="Ordre invalide: hum_warn < hum_crit")

    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            UPDATE rooms
            SET temp_warn = %s, temp_crit = %s, hum_warn = %s, hum_crit = %s,
                co2_warn = %s, co2_crit = %s, temp_recover = %s, co2_recover = %s,
                updated_at = NOW()
            WHERE room_id = %s
            RETURNING *
            """,
            (
                merged["temp_warn"],
                merged["temp_crit"],
                merged["hum_warn"],
                merged["hum_crit"],
                merged["co2_warn"],
                merged["co2_crit"],
                merged["temp_recover"],
                merged["co2_recover"],
                room_id,
            ),
        )
        updated = cur.fetchone()
        cur.execute(
            "INSERT INTO events (room_id, severity, event_type, message) VALUES (%s, %s, %s, %s)",
            (room_id, "info", "thresholds_updated", f"Seuils mis à jour: {updates}"),
        )

    publish_platform(
        f"smartenv/platform/{room_id}/cmd",
        {
            "source": "dashboard",
            "thresholds": {k: updated[k] for k in (
                "temp_warn", "temp_crit", "hum_warn", "hum_crit",
                "co2_warn", "co2_crit", "temp_recover", "co2_recover",
            )},
        },
    )
    return updated


@app.post("/api/rooms/{room_id}/sim")
def trigger_sim(room_id: str, body: SimRequest):
    ensure_room_exists(room_id)
    payload = {"action": body.action}
    if body.action == "anomaly":
        payload["type"] = body.type or "heat"
    publish_platform(f"smartenv/platform/{room_id}/sim", payload)

    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO events (room_id, severity, event_type, message) VALUES (%s, %s, %s, %s)",
            (room_id, "info", "simulation", f"Action simulation lancée: {payload}"),
        )
    return {"ok": True, "room_id": room_id, "sent": payload}


@app.get("/api/measurements/export")
def export_measurements(limit: int = Query(default=300, ge=1, le=5000)):
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT recorded_at, room_id, device_id, temperature, humidity, co2,
                   temp_avg, hum_avg, co2_avg, status
            FROM measurements
            ORDER BY recorded_at DESC
            LIMIT %s
            """,
            (limit,),
        )
        rows = cur.fetchall()

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["recorded_at", "room_id", "device_id", "temperature", "humidity", "co2", "temp_avg", "hum_avg", "co2_avg", "status"])
    for r in rows:
        writer.writerow([
            r["recorded_at"].isoformat(), r["room_id"], r["device_id"],
            r["temperature"], r["humidity"], r["co2"],
            r["temp_avg"], r["hum_avg"], r["co2_avg"], r["status"],
        ])
    buf.seek(0)
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=smartenv_measurements.csv"},
    )
