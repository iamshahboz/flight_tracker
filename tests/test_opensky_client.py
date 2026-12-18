import json
from datetime import UTC, datetime
from pathlib import Path

from skywatch.opensky.parser import parse_states

SAMPLE = json.loads((Path(__file__).parent / "fixtures" / "opensky_states_sample.json").read_text())
# NOTE: the sample is hand-written in OpenSky's documented format, not a recorded response.


def by_icao(result):
    return {s.icao24: s for s in result.states}


def test_counts_good_skipped_and_invalid_rows():
    result = parse_states(SAMPLE)
    assert len(result.states) == 4  # 4b1814, 3c6444, e49407, 06a0af
    assert result.skipped_no_position == 1  # abc123
    assert result.skipped_stale == 1  # 5c0ffe has a position but no time_position
    assert result.invalid_rows == 2  # bad hex icao24 + a too-short row


def test_api_time_is_utc():
    assert parse_states(SAMPLE).api_time == datetime.fromtimestamp(1766000010, tz=UTC)


def test_callsign_is_trimmed_and_empty_becomes_none():
    states = by_icao(parse_states(SAMPLE))
    assert states["4b1814"].callsign == "SWR123"
    assert states["3c6444"].callsign is None


def test_empty_squawk_becomes_none_and_real_squawk_is_kept():
    states = by_icao(parse_states(SAMPLE))
    assert states["06a0af"].squawk is None
    assert states["e49407"].squawk == "7700"
    assert states["4b1814"].squawk == "1000"


def test_position_time_is_the_position_report_time():
    states = by_icao(parse_states(SAMPLE))
    assert states["e49407"].time == datetime.fromtimestamp(1766000005, tz=UTC)
    assert states["4b1814"].time == datetime.fromtimestamp(1766000000, tz=UTC)


def test_stale_position_is_skipped_not_given_a_made_up_time():
    result = parse_states(SAMPLE)
    assert "5c0ffe" not in by_icao(result)
    assert result.skipped_stale == 1


def test_category_only_present_on_extended_rows():
    states = by_icao(parse_states(SAMPLE))
    assert states["3c6444"].category == 4
    assert states["4b1814"].category is None


def test_fields_are_mapped_to_the_right_columns():
    s = by_icao(parse_states(SAMPLE))["4b1814"]
    assert (s.longitude, s.latitude) == (8.55, 47.45)
    assert s.baro_altitude_m == 10000.5
    assert s.geo_altitude_m == 10100.0
    assert s.velocity_ms == 230.1
    assert s.heading_deg == 95.0
    assert s.vertical_rate_ms == 0.0
    assert s.on_ground is False
    assert s.position_source == 0


def test_on_ground_flag_and_negative_vertical_rate():
    states = by_icao(parse_states(SAMPLE))
    assert states["3c6444"].on_ground is True
    assert states["e49407"].vertical_rate_ms == -5.5


def test_null_states_means_empty_not_error():
    result = parse_states({"time": 1766000010, "states": None})
    assert result.states == []
    assert result.skipped_no_position == 0
    assert result.skipped_stale == 0
    assert result.invalid_rows == 0


def test_out_of_range_coordinates_are_invalid_not_fatal():
    row = [
        "4b1814", "X", "C", 1, 2, 500.0, 47.0, 1.0,
        False, 1.0, 1.0, 0.0, None, 1.0, None, False, 0,
    ]
    result = parse_states({"time": 1, "states": [row]})
    assert result.states == [] and result.invalid_rows == 1