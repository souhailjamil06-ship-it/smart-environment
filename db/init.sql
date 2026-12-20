CREATE TABLE IF NOT EXISTS rooms (
    room_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    room_type TEXT NOT NULL,
    capacity INT NOT NULL,
    exposure TEXT NOT NULL,
    temp_warn DOUBLE PRECISION NOT NULL DEFAULT 26.0,
    temp_crit DOUBLE PRECISION NOT NULL DEFAULT 29.0,
    hum_warn DOUBLE PRECISION NOT NULL DEFAULT 65.0,
    hum_crit DOUBLE PRECISION NOT NULL DEFAULT 75.0,
    co2_warn INT NOT NULL DEFAULT 900,
    co2_crit INT NOT NULL DEFAULT 1200,
    temp_recover DOUBLE PRECISION NOT NULL DEFAULT 24.5,
    co2_recover INT NOT NULL DEFAULT 750,
    mode TEXT NOT NULL DEFAULT 'AUTO' CHECK (mode IN ('AUTO', 'MANUAL')),
    actuator_state TEXT NOT NULL DEFAULT 'OFF' CHECK (actuator_state IN ('ON', 'OFF')),
    status TEXT NOT NULL DEFAULT 'normal' CHECK (status IN ('normal', 'attention', 'critique')),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS measurements (
    id BIGSERIAL PRIMARY KEY,
    room_id TEXT NOT NULL REFERENCES rooms(room_id),
    device_id TEXT NOT NULL,
    temperature DOUBLE PRECISION NOT NULL,
    humidity DOUBLE PRECISION NOT NULL,
    co2 INT NOT NULL,
    temp_avg DOUBLE PRECISION,
    hum_avg DOUBLE PRECISION,
    co2_avg DOUBLE PRECISION,
    status TEXT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_measurements_room_time
    ON measurements (room_id, recorded_at DESC);

CREATE TABLE IF NOT EXISTS commands (
    id BIGSERIAL PRIMARY KEY,
    room_id TEXT NOT NULL REFERENCES rooms(room_id),
    actuator TEXT NOT NULL,
    command TEXT NOT NULL CHECK (command IN ('ON', 'OFF')),
    source TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS events (
    id BIGSERIAL PRIMARY KEY,
    room_id TEXT,
    severity TEXT NOT NULL,
    event_type TEXT NOT NULL,
    message TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_events_time ON events (created_at DESC);

INSERT INTO rooms (room_id, name, room_type, capacity, exposure) VALUES
    ('salle-a101', 'Living Room', 'Living', 40, 'Sud'),
    ('salle-b204', 'Garage', 'Garage', 25, 'Nord'),
    ('labo-c03', 'Bedroom', 'Bedroom', 15, 'Est')
ON CONFLICT (room_id) DO NOTHING;
