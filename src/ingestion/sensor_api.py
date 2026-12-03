"""API HTTP qui diffuse les mesures simulées en temps réel (Server-Sent Events)."""

from __future__ import annotations

import asyncio
import json
import random
from datetime import datetime, timezone
from typing import Any, AsyncIterator

from fastapi import FastAPI, Query
from fastapi.responses import StreamingResponse

from src.ingestion.sensor_generator import generate_event, generate_sensors

app = FastAPI(
    title="Air Quality Sensor Simulator",
    description="Capteurs IoT simulés et flux de mesures temps réel en SSE.",
    version="1.0.0",
)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/sensors")
def sensors(count: int = Query(default=5, ge=1, le=500)) -> list[dict[str, Any]]:
    """Retourne un inventaire neuf de capteurs simulés."""
    return generate_sensors(count)


async def event_stream(
    sensor_count: int,
    interval_seconds: float,
    anomaly_probability: float,
    missing_probability: float,
) -> AsyncIterator[str]:
    """Produit des événements SSE, un événement par capteur actif et par cycle."""
    rng = random.Random()
    devices = generate_sensors(sensor_count, rng=rng)
    # Les capteurs inactifs ne publient pas ; garantir au moins un producteur.
    if not any(sensor["status"] == "active" for sensor in devices):
        devices[0]["status"] = "active"
    sequence = 0
    previous: dict[str, dict[str, float]] = {}
    while True:
        now = datetime.now(timezone.utc)
        for sensor in devices:
            if sensor["status"] != "active":
                continue
            event = generate_event(
                sensor["sensor_id"], now, sequence=sequence, rng=rng,
                anomaly_probability=anomaly_probability,
                missing_probability=missing_probability,
                previous_measurements=previous.get(sensor["sensor_id"]),
                location={"lat": sensor["latitude"], "lon": sensor["longitude"]},
            )
            previous.setdefault(sensor["sensor_id"], {}).update(
                {field: value for field, value in event["measurements"].items() if value is not None}
            )
            # SSE fournit un identifiant et un type pour faciliter la reprise côté client.
            yield f"id: {sequence}\nevent: measurement\ndata: {json.dumps(event, ensure_ascii=False, allow_nan=False)}\n\n"
            sequence += 1
        await asyncio.sleep(interval_seconds)


@app.get("/events")
async def events(
    sensor_count: int = Query(default=5, ge=1, le=500),
    interval_seconds: float = Query(default=1.0, gt=0, le=3600),
    anomaly_probability: float = Query(default=0.02, ge=0, le=1),
    missing_probability: float = Query(default=0.01, ge=0, le=1),
) -> StreamingResponse:
    """Ouvre un flux SSE continu. Arrêter la connexion pour interrompre le flux."""
    return StreamingResponse(
        event_stream(sensor_count, interval_seconds, anomaly_probability, missing_probability),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
    )


def main() -> None:
    import uvicorn

    uvicorn.run("src.ingestion.sensor_api:app", host="0.0.0.0", port=8000)


if __name__ == "__main__":
    main()
