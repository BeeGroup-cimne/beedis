"""Offline tests for the consumption parser (no Datadis credentials needed).

Run from the repo root: python -m pytest tests/test_consumption_parse.py
The raw patterns below mirror real Datadis responses: `time` is the END of each interval, and on the autumn DST
change the extra local hour is repeated (first occurrence = summer time, second = winter time).
"""
from datetime import timezone
from src.beedis import datadis
from src.beedis.datadis import __consumption_parse__ as parse

datadis.Datadis.timezone = "Europe/Madrid"


def rows(date, times):
    return [{"cups": "X", "date": date, "time": t, "consumptionKWh": 1.0} for t in times]


def hours(n=24):
    return [f"{h:02d}:00" for h in range(1, n + 1)]


def quarters():
    return [f"{(m // 60):02d}:{m % 60:02d}" for m in range(15, 24 * 60 + 1, 15)]


def utc_steps(out):
    utc = [o["datetime"].astimezone(timezone.utc) for o in out]
    return {(b - a).total_seconds() / 60 for a, b in zip(utc, utc[1:])}


def test_hourly_day():
    out = parse(rows("2026/01/10", hours()))
    assert len(out) == 24 and utc_steps(out) == {60.0}
    assert out[0]["datetime"].strftime("%H:%M") == "00:00"  # end 01:00 -> start 00:00 (Madrid)
    assert out[-1]["datetime"].strftime("%H:%M") == "23:00"


def test_quarter_hourly_day():
    out = parse(rows("2026/01/10", quarters()))
    assert len(out) == 96 and utc_steps(out) == {15.0}
    assert out[0]["datetime"].strftime("%H:%M") == "00:00"  # end 00:15 -> start 00:00 (was previous day 23:15)
    assert out[-1]["datetime"].strftime("%H:%M") == "23:45"


def test_quarter_hourly_autumn_dst():
    q = quarters()
    # real pattern: each local time of the repeated hour appears twice, adjacent
    times = [t for t in q for _ in range(2 if "02:00" < t <= "03:00" else 1)]
    out = parse(rows("2026/10/25", times))
    assert len(out) == 100 and utc_steps(out) == {15.0}


def test_quarter_hourly_spring_dst():
    q = [t for t in quarters() if not ("02:00" < t <= "03:00")]  # 02:15..03:00 end times don't exist
    out = parse(rows("2026/03/29", q))
    assert len(out) == 92 and utc_steps(out) == {15.0}


def test_hourly_spring_dst():
    times = [t for t in hours() if t != "03:00"]  # end 03:00 (= 02:00-03:00 local) doesn't exist
    out = parse(rows("2026/03/29", times))
    assert len(out) == 23 and utc_steps(out) == {60.0}


def test_hourly_autumn_dst():
    times = hours()[:2] + ["03:00"] + hours()[2:]
    out = parse(rows("2026/10/25", times))
    assert len(out) == 25 and utc_steps(out) == {60.0}


def test_mixed_resolutions_in_one_response():
    out = parse(rows("2026/01/10", hours()) + rows("2026/01/11", quarters()))
    assert len(out) == 24 + 96
