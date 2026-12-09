"""Real-time ingest: HSL High-Frequency Positioning (HFP) over MQTT, into Kafka or files.

HSL (Helsinki Region Transport) publishes every bus, tram and metro event as it happens on
an open MQTT broker (``mqtt.hsl.fi``, no key, CC BY 4.0). Each message has a topic such as

    /hfp/v2/journey/ongoing/vp/bus/0017/00072/4445/2/Kivistö/21:54/4330220/4/60;24/38/55/78

and a JSON payload with one key, the event type::

    {"VP": {"desi": "445", "dir": "2", "oper": 17, "veh": 72, "tst": "...Z", "spd": 11.37,
            "lat": 60.357758, "long": 24.85877, "dl": -28, "odo": 4655, "drst": 0,
            "oday": "2026-12-09", "start": "21:54", "stop": 4330220, "route": "4445", ...}}

This bridge subscribes, optionally thins out the position pings (``vp``, about 1 per second
per vehicle), and writes every message unchanged to

* Kafka topic ``hfp.raw``: key ``oper/veh``, value the raw payload, the MQTT topic and the
  receive time in headers; or
* JSON-lines files, one per minute: ``{"mqtt_topic", "received_at", "payload"}``.

Stop events (arrivals, departures, door openings, passing a stop) are always kept: they are
what the punctuality analysis is built on.

Data: Helsinki Region Transport (HSL), https://digitransit.fi/en/developers/apis/5-realtime-api/
licensed under CC BY 4.0.
"""

from __future__ import annotations

import contextlib
import gzip
import json
import signal
import ssl
import threading
import time
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

HSL_BROKER = "mqtt.hsl.fi"
HSL_PORT = 8883
KAFKA_TOPIC = "hfp.raw"

#: Event types kept by default. vp = vehicle position; the rest are stop / door events.
DEFAULT_EVENT_TYPES = ("vp", "arr", "dep", "ars", "pde", "pas", "doo", "doc")


def parse_topic(topic: str) -> dict[str, str]:
    """The fields encoded in an HFP v2 topic (those the bridge filters on)."""
    parts = topic.split("/")
    # ['', 'hfp', 'v2', 'journey', 'ongoing', 'vp', 'bus', '0017', '00072', '4445', ...]
    fields = {
        "journey_type": parts[3],
        "temporal_type": parts[4],
        "event_type": parts[5],
        "transport_mode": parts[6],
        "operator_id": parts[7],
        "vehicle_number": parts[8],
    }
    if len(parts) > 9:
        fields["route_id"] = parts[9]
    return fields


class Sink(Protocol):
    def write(self, mqtt_topic: str, payload: bytes, received_at: datetime, key: str) -> None: ...
    def close(self) -> None: ...


class FileSink:
    """One JSON-lines file per minute; a file is renamed into place only when complete."""

    def __init__(self, landing_dir: str, compress: bool = False):
        self.dir = Path(landing_dir) / "hfp"
        self.dir.mkdir(parents=True, exist_ok=True)
        self.compress = compress
        self._minute: str | None = None
        self._fh = None
        self._tmp: Path | None = None

    def _final(self) -> Path:
        assert self._tmp is not None
        return self._tmp.with_name(self._tmp.name.lstrip(".").removesuffix(".tmp"))

    def _rotate(self, minute: str) -> None:
        self.close()
        ext = ".jsonl.gz" if self.compress else ".jsonl"
        self._tmp = self.dir / f".{minute}{ext}.tmp"
        # The handle stays open across write() calls until the minute rolls over.
        self._fh = (
            gzip.open(self._tmp, "wt", encoding="utf-8")  # noqa: SIM115
            if self.compress
            else open(self._tmp, "w", encoding="utf-8")  # noqa: SIM115
        )
        self._minute = minute

    def write(self, mqtt_topic: str, payload: bytes, received_at: datetime, key: str) -> None:
        minute = received_at.strftime("%Y-%m-%dT%H-%M")
        if minute != self._minute:
            self._rotate(minute)
        line = {
            "mqtt_topic": mqtt_topic,
            "received_at": received_at.isoformat(),
            "payload": payload.decode("utf-8", errors="replace"),
        }
        self._fh.write(json.dumps(line, ensure_ascii=False) + "\n")

    def close(self) -> None:
        if self._fh is not None:
            self._fh.close()
            self._tmp.replace(self._final())
            self._fh = None


class KafkaSink:
    def __init__(self, bootstrap_servers: str, topic: str = KAFKA_TOPIC):
        from confluent_kafka import Producer

        self.topic = topic
        self.producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "linger.ms": 100,
                "compression.type": "zstd",
                "enable.idempotence": True,
            }
        )
        self._n = 0

    def write(self, mqtt_topic: str, payload: bytes, received_at: datetime, key: str) -> None:
        headers = [
            ("mqtt_topic", mqtt_topic.encode()),
            ("received_at", received_at.isoformat().encode()),
        ]
        while True:
            try:
                self.producer.produce(
                    self.topic,
                    key=key.encode(),
                    value=payload,
                    headers=headers,
                    timestamp=int(received_at.timestamp() * 1000),
                )
                break
            except BufferError:  # local queue full: let the producer drain, then retry
                self.producer.poll(0.5)
        self._n += 1
        if self._n % 1000 == 0:
            self.producer.poll(0)

    def close(self) -> None:
        remaining = self.producer.flush(30)
        if remaining:
            raise RuntimeError(f"{remaining} messages were not delivered to Kafka")


class HfpBridge:
    def __init__(
        self,
        sink: Sink,
        modes: tuple[str, ...] = ("bus",),
        event_types: tuple[str, ...] = DEFAULT_EVENT_TYPES,
        vp_every_s: float = 10.0,
        routes: set[str] | None = None,
    ):
        self.sink = sink
        self.modes = modes
        self.event_types = event_types
        self.vp_every_s = vp_every_s
        self.routes = routes
        self.stats: Counter[str] = Counter()
        self._last_vp: dict[str, float] = {}
        self._lock = threading.Lock()

    def subscriptions(self) -> list[str]:
        return [
            f"/hfp/v2/journey/ongoing/{et}/{mode}/#"
            for et in self.event_types
            for mode in self.modes
        ]

    def handle(self, mqtt_topic: str, payload: bytes, now: float | None = None) -> bool:
        """Filter one message and pass it to the sink; returns whether it was kept."""
        now = time.time() if now is None else now
        t = parse_topic(mqtt_topic)
        key = f"{t['operator_id']}/{t['vehicle_number']}"
        if self.routes is not None and t.get("route_id") not in self.routes:
            return False
        if t["event_type"] == "vp" and self.vp_every_s > 0:
            last = self._last_vp.get(key)
            if last is not None and now - last < self.vp_every_s:
                self.stats["vp_thinned"] += 1
                return False
            self._last_vp[key] = now
        with self._lock:
            self.sink.write(mqtt_topic, payload, datetime.fromtimestamp(now, UTC), key)
        self.stats[t["event_type"]] += 1
        return True

    def run(self, duration_s: float | None = None, report_every_s: float = 30.0) -> Counter[str]:
        import paho.mqtt.client as mqtt

        stop = threading.Event()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(ValueError):  # not in the main thread
                signal.signal(sig, lambda *_: stop.set())

        def on_connect(client, userdata, flags, reason_code, properties=None):
            print(f"    connected to {HSL_BROKER} ({reason_code}); subscribing", flush=True)
            for sub in self.subscriptions():
                client.subscribe(sub, qos=0)

        def on_message(client, userdata, msg):
            try:
                self.handle(msg.topic, msg.payload)
            except Exception as exc:  # keep the bridge alive; count and move on
                self.stats["errors"] += 1
                if self.stats["errors"] <= 5:
                    print(f"    error handling {msg.topic}: {exc!r}", flush=True)

        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, clean_session=True)
        client.tls_set(cert_reqs=ssl.CERT_REQUIRED)
        client.on_connect = on_connect
        client.on_message = on_message
        client.reconnect_delay_set(min_delay=1, max_delay=60)
        client.connect(HSL_BROKER, HSL_PORT, keepalive=60)
        client.loop_start()
        started = last_report = time.monotonic()
        try:
            while not stop.is_set():
                if duration_s is not None and time.monotonic() - started >= duration_s:
                    break
                stop.wait(1.0)
                if time.monotonic() - last_report >= report_every_s:
                    kept = sum(
                        v for k, v in self.stats.items() if k not in ("vp_thinned", "errors")
                    )
                    print(
                        f"    {kept:,} kept, {self.stats['vp_thinned']:,} vp thinned: "
                        f"{dict(self.stats.most_common(6))}",
                        flush=True,
                    )
                    last_report = time.monotonic()
        finally:
            client.loop_stop()
            client.disconnect()
            self.sink.close()
        return self.stats
