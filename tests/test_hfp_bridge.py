import gzip
import json
from datetime import UTC, datetime

from fleet_lakehouse.ingest.hfp import FileSink, HfpBridge, parse_topic

TOPIC = "/hfp/v2/journey/ongoing/vp/bus/0017/00072/4445/2/Kivistö/21:54/4330220/4/60;24/38/55/78"
DEP_TOPIC = TOPIC.replace("/vp/", "/dep/")


class ListSink:
    def __init__(self):
        self.rows = []

    def write(self, mqtt_topic, payload, received_at, key):
        self.rows.append((mqtt_topic, payload, key))

    def close(self):
        pass


def test_parse_topic():
    t = parse_topic(TOPIC)
    assert t["event_type"] == "vp"
    assert t["transport_mode"] == "bus"
    assert (t["operator_id"], t["vehicle_number"], t["route_id"]) == ("0017", "00072", "4445")


def test_positions_are_thinned_per_vehicle_but_stop_events_are_not():
    sink = ListSink()
    bridge = HfpBridge(sink, vp_every_s=10)
    kept = [bridge.handle(TOPIC, b"{}", now=t) for t in (0, 1, 5, 10.5, 11)]
    assert kept == [True, False, False, True, False]
    assert all(bridge.handle(DEP_TOPIC, b"{}", now=t) for t in (0, 1, 2))
    assert len(sink.rows) == 5
    assert sink.rows[0][2] == "0017/00072"


def test_route_filter():
    bridge = HfpBridge(ListSink(), vp_every_s=0, routes={"1550"})
    assert not bridge.handle(TOPIC, b"{}", now=0)


def test_file_sink_writes_one_complete_file_per_minute(tmp_path):
    sink = FileSink(str(tmp_path), compress=True)
    t0 = datetime(2026, 12, 9, 20, 4, 59, tzinfo=UTC)
    t1 = datetime(2026, 12, 9, 20, 5, 1, tzinfo=UTC)
    sink.write(TOPIC, b'{"VP": {}}', t0, "k")
    sink.write(TOPIC, b'{"VP": {}}', t1, "k")
    sink.close()
    files = sorted(p.name for p in (tmp_path / "hfp").iterdir())
    assert files == ["2026-12-09T20-04.jsonl.gz", "2026-12-09T20-05.jsonl.gz"]
    with gzip.open(tmp_path / "hfp" / files[0], "rt") as f:
        line = json.loads(f.readline())
    assert line["mqtt_topic"] == TOPIC and line["payload"] == '{"VP": {}}'
