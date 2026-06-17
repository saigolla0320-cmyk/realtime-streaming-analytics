import json
import sys
from pathlib import Path

# tests live alongside the code, just add the dirs to path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "producers"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "consumers"))

from events import Event, make_random_event, EVENT_TYPES
from dead_letter import validate_event


def test_event_roundtrip():
    ev = make_random_event()
    raw = ev.to_json()
    back = Event.from_json(raw)
    assert back.event_id == ev.event_id
    assert back.event_type == ev.event_type


def test_random_event_has_valid_type():
    for _ in range(50):
        ev = make_random_event()
        assert ev.event_type in EVENT_TYPES


def test_only_purchases_have_amount():
    # views and add_to_cart shouldn't carry an amount
    for _ in range(100):
        ev = make_random_event()
        if ev.event_type in ("page_view", "add_to_cart"):
            assert ev.amount == 0.0


def test_validate_good_event():
    raw = make_random_event().to_json()
    ok, reason = validate_event(raw)
    assert ok
    assert reason == ""


def test_validate_bad_json():
    ok, reason = validate_event("{not json")
    assert not ok
    assert "json" in reason


def test_validate_missing_fields():
    ok, reason = validate_event(json.dumps({"event_id": "x"}))
    assert not ok
    assert "missing" in reason


def test_validate_negative_amount():
    bad = json.dumps({
        "event_id": "x", "event_type": "payment",
        "user_id": "u1", "ts": "2024-01-01", "amount": -5,
    })
    ok, reason = validate_event(bad)
    assert not ok
    assert "negative" in reason
