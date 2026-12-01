CREATE TABLE IF NOT EXISTS mesure (
    station_id       TEXT NOT NULL,
    horodatage       TIMESTAMPTZ NOT NULL,
    temperature_c    DOUBLE PRECISION NOT NULL CHECK (temperature_c BETWEEN -50 AND 60),
    vent_kmh         DOUBLE PRECISION NOT NULL CHECK (vent_kmh BETWEEN 0 AND 300),
    source           TEXT NOT NULL,
    recu_le          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (station_id, horodatage)
);

CREATE INDEX IF NOT EXISTS idx_mesure_date ON mesure(horodatage DESC);

CREATE TABLE IF NOT EXISTS rejet (
    id              BIGSERIAL PRIMARY KEY,
    evenement_id    TEXT NOT NULL UNIQUE,
    recu_le         TIMESTAMPTZ NOT NULL DEFAULT now(),
    source          TEXT NOT NULL,
    contenu         JSONB NOT NULL,
    raison          TEXT NOT NULL
);
