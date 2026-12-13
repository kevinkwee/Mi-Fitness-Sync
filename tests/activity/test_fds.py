from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from mi_fitness_sync.activity.fds import ActivityFdsService
from mi_fitness_sync.activity.models import Activity
from mi_fitness_sync.activity.utils import build_fds_suffix
from mi_fitness_sync.fds.sport_records import SportSample


def _make_activity(
    *,
    sid: str = "123456789",
    record_time: int = 1700000100,
    report_time: int = 1700000000,
    proto_type: int = 22,
    timezone_offset: int = 28,
) -> Activity:
    """Build an Activity with explicit record-level and report-level timestamps."""
    return Activity(
        activity_id=f"{sid}:outdoor_running:{record_time}",
        sid=sid,
        key="outdoor_running",
        category="outdoor_run",
        sport_type=proto_type,
        title="Test Run",
        start_time=record_time,
        end_time=record_time + 3600,
        duration_seconds=3600,
        distance_meters=5000,
        calories=300,
        steps=6000,
        sync_state="server",
        next_key=None,
        raw_record={"sid": sid, "key": "outdoor_running", "time": record_time},
        raw_report={
            "time": report_time,
            "proto_type": proto_type,
            "timezone": timezone_offset,
        },
    )


def _make_service() -> ActivityFdsService:
    return ActivityFdsService(
        session=MagicMock(),
        transport=MagicMock(),
        timeout=10,
        cache=None,
    )


class TestBuildContext:
    """Verify _build_context uses the report-level timestamp, not the record-level one."""

    def test_uses_report_time_when_record_and_report_differ(self) -> None:
        activity = _make_activity(record_time=1700000100, report_time=1700000000)
        service = _make_service()

        context = service._build_context(activity)

        assert context is not None
        assert context.timestamp == 1700000000, (
            "Expected report-level timestamp, got record-level timestamp"
        )

    def test_falls_back_to_start_time_when_report_time_missing(self) -> None:
        activity = _make_activity(record_time=1700000100, report_time=1700000000)
        activity.raw_report.pop("time")
        service = _make_service()

        context = service._build_context(activity)

        assert context is not None
        assert context.timestamp == activity.start_time

    def test_context_fields_populated_from_report(self) -> None:
        activity = _make_activity(proto_type=22, timezone_offset=28)
        service = _make_service()

        context = service._build_context(activity)

        assert context is not None
        assert context.sid == activity.sid
        assert context.proto_type == 22
        assert context.timezone_offset == 28


class TestRequestItemUsesReportTimestamp:
    """End-to-end: divergent timestamps produce FDS suffix from report time."""

    def test_request_item_suffix_uses_report_timestamp(self) -> None:
        record_time = 1700000100
        report_time = 1700000000
        activity = _make_activity(record_time=record_time, report_time=report_time)
        service = _make_service()

        context = service._build_context(activity)
        assert context is not None

        item = service._build_request_item(context, file_type=0)

        expected_suffix = build_fds_suffix(
            sid=activity.sid,
            timestamp=report_time,
            timezone_offset=28,
            sport_type=22,
            file_type=0,
        )
        wrong_suffix = build_fds_suffix(
            sid=activity.sid,
            timestamp=record_time,
            timezone_offset=28,
            sport_type=22,
            file_type=0,
        )

        assert item["suffix"] == expected_suffix
        assert item["timestamp"] == report_time
        assert item["suffix"] != wrong_suffix, "Suffix must NOT match the record-level timestamp"


class TestSportSamplesKeepSwimData:
    """Per-length swim data survives the FDS hand-off with string extras keys and the pace."""

    def test_sport_samples_keep_pace_and_per_length_values(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        activity = _make_activity(proto_type=9)
        suffix = build_fds_suffix(
            sid=activity.sid,
            timestamp=1700000000,
            timezone_offset=28,
            sport_type=9,
            file_type=0,
        )
        parsed = [
            SportSample(
                timestamp=1700000060, distance=25, pace=240, extras={17: 23, 1: 1700000060, 16: 23}
            )
        ]
        monkeypatch.setattr(
            "mi_fitness_sync.activity.fds.download_and_parse_sport_record",
            lambda *args, **kwargs: parsed,
        )

        samples = _make_service().try_download_sport_samples(activity, {f"{suffix}_1700000000": {}})

        assert samples[0].raw_sample == {
            "source": "fds_sport_record",
            "pace": 240,
            "extras": {"1": 1700000060, "16": 23, "17": 23},
        }
        assert list(samples[0].raw_sample["extras"]) == ["1", "16", "17"]


def _download_sport_samples(
    monkeypatch: pytest.MonkeyPatch, proto_type: int, parsed: list[SportSample]
) -> dict[int, float | None]:
    activity = _make_activity(proto_type=proto_type)
    suffix = build_fds_suffix(
        sid=activity.sid,
        timestamp=1700000000,
        timezone_offset=28,
        sport_type=proto_type,
        file_type=0,
    )
    monkeypatch.setattr(
        "mi_fitness_sync.activity.fds.download_and_parse_sport_record",
        lambda *args, **kwargs: parsed,
    )
    samples = _make_service().try_download_sport_samples(activity, {f"{suffix}_1700000000": {}})
    return {sample.timestamp: sample.distance_meters for sample in samples}


class TestSportSampleDistance:
    """FDS per-second distance deltas in decimetres become a cumulative distance in metres."""

    @pytest.mark.parametrize("proto_type", [1, 2, 4, 5, 15, 22])
    def test_outdoor_sample_distance_cumulative_meters(
        self, monkeypatch: pytest.MonkeyPatch, proto_type: int
    ) -> None:
        parsed = [
            SportSample(timestamp=1700000001, distance=10),
            SportSample(timestamp=1700000002, distance=20),
            SportSample(timestamp=1700000003, distance=0),
            SportSample(timestamp=1700000004, distance=80),
        ]

        distances = _download_sport_samples(monkeypatch, proto_type, parsed)

        assert distances == {
            1700000001: 1.0,
            1700000002: 3.0,
            1700000003: 3.0,
            1700000004: 11.0,
        }

    def test_outdoor_sample_distance_summed_in_time_order(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        parsed = [
            SportSample(timestamp=1700000003, distance=30),
            SportSample(timestamp=1700000001, distance=10),
            SportSample(timestamp=1700000002, distance=20),
        ]

        distances = _download_sport_samples(monkeypatch, 1, parsed)

        assert distances == {1700000001: 1.0, 1700000002: 3.0, 1700000003: 6.0}

    def test_outdoor_sample_distance_missing_keeps_running_total(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        parsed = [
            SportSample(timestamp=1700000001, distance=10),
            SportSample(timestamp=1700000002, distance=None),
            SportSample(timestamp=1700000003, distance=20),
        ]

        distances = _download_sport_samples(monkeypatch, 1, parsed)

        assert distances == {1700000001: 1.0, 1700000002: None, 1700000003: 3.0}

    @pytest.mark.parametrize("proto_type", [6, 9])
    def test_unverified_sample_distance_kept_raw(
        self, monkeypatch: pytest.MonkeyPatch, proto_type: int
    ) -> None:
        parsed = [
            SportSample(timestamp=1700000060, distance=25),
            SportSample(timestamp=1700000120, distance=25),
        ]

        distances = _download_sport_samples(monkeypatch, proto_type, parsed)

        assert distances == {1700000060: 25.0, 1700000120: 25.0}
