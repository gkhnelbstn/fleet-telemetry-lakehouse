import json

from pyspark.sql import functions as F

from fleet_lakehouse.jobs.silver import parse, to_silver

TOPIC = "/hfp/v2/journey/ongoing/{t}/bus/0017/00072/4445/2/Kivistö/21:54/4330220/4/60;24/38/55/78"
BASE = {
    "desi": "445",
    "dir": "2",
    "oper": 17,
    "veh": 72,
    "tst": "2026-12-09T20:01:30.250Z",
    "spd": 11.37,
    "hdg": 160,
    "lat": 60.357758,
    "long": 24.85877,
    "dl": -28,
    "odo": 4655,
    "drst": 0,
    "oday": "2026-12-09",
    "start": "21:54",
    "loc": "GPS",
    "stop": 4330220,
    "route": "4445",
    "occu": 0,
}


def _bronze(spark, rows):
    return (
        spark.createDataFrame(
            [(TOPIC.format(t=t.lower()), p) for t, p in rows], "mqtt_topic string, payload string"
        )
        .withColumn("received_at", F.current_timestamp())
        .withColumn("ingest_ts", F.current_timestamp())
    )


def _msg(event_type, **over):
    return event_type, json.dumps({event_type: {**BASE, **over}})


def test_valid_events_pass_and_get_typed_columns(spark):
    dep = _msg("DEP", ttarr="2026-12-09T20:01:00.000Z", ttdep="2026-12-09T20:01:00.000Z")
    parsed = parse(_bronze(spark, [_msg("VP"), dep]))
    assert parsed.where(F.size("dq_errors") > 0).count() == 0
    rows = {r.event_type: r for r in to_silver(parsed).collect()}
    vp = rows["VP"]
    assert vp.vehicle_id == "17/72" and vp.route_id == "4445" and vp.transport_mode == "bus"
    assert vp.delay_s == 28  # dl -28 means 28 s behind schedule
    assert vp.journey_id == "2026-12-09|4445|2|21:54"
    assert rows["DEP"].scheduled_departure_ts is not None


def test_bad_events_get_named_rules(spark):
    bad = [
        ("VP", "not json"),
        _msg("VP", lat=None, long=None, loc="N/A"),
        _msg("DEP", stop=None),
        _msg("VP", spd=-3.0),
        _msg("VP", tst="yesterday"),
    ]
    errors = [r.dq_errors for r in parse(_bronze(spark, bad)).collect()]
    assert "unparseable_payload" in errors[0]
    assert errors[1] == ["missing_position"]
    assert errors[2] == ["missing_stop"]
    assert errors[3] == ["invalid_speed"]
    assert "invalid_tst" in errors[4]


def test_duplicates_collapse_to_one_row(spark):
    vp = _msg("VP")
    assert to_silver(parse(_bronze(spark, [vp, vp, vp]))).count() == 1
