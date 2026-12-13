from __future__ import annotations

from mi_fitness_sync.activity.models import Activity, ActivitySample, TrackPoint
from mi_fitness_sync.activity.utils import (
    build_fds_suffix,
    find_fds_entry,
    merge_fds_samples_into_track_points,
    parse_activity_id,
    render_activities_table,
)


def test_render_activities_table_handles_empty_list() -> None:
    assert render_activities_table([]) == "No activities matched the requested time window."


def test_parse_activity_id_round_trips_list_format() -> None:
    assert parse_activity_id("sid-1:key-1:1717200000") == ("sid-1", "key-1", 1717200000)


def test_build_fds_suffix_matches_android_server_key_format() -> None:
    assert (
        build_fds_suffix(
            sid="123456789",
            timestamp=1700000003,
            timezone_offset=28,
            sport_type=22,
            file_type=0,
        )
        == "A_FTZRzY_98O8HYCOBHMq32eZZczDTKeuNEE"
    )


def test_build_fds_suffix_uses_underscore_separator() -> None:
    result = build_fds_suffix(
        sid="test-sid",
        timestamp=1000000,
        timezone_offset=0,
        sport_type=1,
        file_type=0,
    )

    assert not result.startswith(":")
    assert ":" not in result.split("_", 1)[0]


def test_find_fds_entry_exact_server_key_match() -> None:
    downloads = {"abc_123": {"url": "http://x", "obj_key": "k"}}
    assert find_fds_entry(downloads, "abc", 123) == {"url": "http://x", "obj_key": "k"}


def test_find_fds_entry_no_match_returns_none() -> None:
    downloads = {"xyz": {"url": "http://x", "obj_key": "k"}}
    assert find_fds_entry(downloads, "abc", 123) is None


class TestMergeFdsSamplesIntoTrackPoints:
    def test_merges_hr_and_cadence_by_timestamp(self) -> None:
        track_points = [
            TrackPoint(
                timestamp=1000,
                latitude=31.2,
                longitude=121.5,
                altitude_meters=50.0,
                speed_mps=5.0,
                distance_meters=None,
                heart_rate=None,
                cadence=None,
                raw_point={},
            ),
            TrackPoint(
                timestamp=1001,
                latitude=31.201,
                longitude=121.501,
                altitude_meters=51.0,
                speed_mps=5.1,
                distance_meters=None,
                heart_rate=None,
                cadence=None,
                raw_point={},
            ),
        ]
        samples = [
            ActivitySample(
                timestamp=1000,
                start_time=1000,
                end_time=1000,
                duration_seconds=1,
                heart_rate=120,
                cadence=80,
                speed_mps=None,
                distance_meters=None,
                altitude_meters=None,
                steps=None,
                calories=None,
                raw_sample={},
            ),
            ActivitySample(
                timestamp=1001,
                start_time=1001,
                end_time=1001,
                duration_seconds=1,
                heart_rate=125,
                cadence=82,
                speed_mps=None,
                distance_meters=None,
                altitude_meters=None,
                steps=None,
                calories=None,
                raw_sample={},
            ),
        ]

        merge_fds_samples_into_track_points(track_points, samples)

        assert track_points[0].heart_rate == 120
        assert track_points[0].cadence == 80
        assert track_points[1].heart_rate == 125
        assert track_points[1].cadence == 82

    def test_no_overwrite_existing_values(self) -> None:
        track_points = [
            TrackPoint(
                timestamp=1000,
                latitude=31.2,
                longitude=121.5,
                altitude_meters=50.0,
                speed_mps=5.0,
                distance_meters=None,
                heart_rate=115,
                cadence=None,
                raw_point={},
            ),
        ]
        samples = [
            ActivitySample(
                timestamp=1000,
                start_time=1000,
                end_time=1000,
                duration_seconds=1,
                heart_rate=120,
                cadence=80,
                speed_mps=None,
                distance_meters=None,
                altitude_meters=None,
                steps=None,
                calories=None,
                raw_sample={},
            ),
        ]

        merge_fds_samples_into_track_points(track_points, samples)

        assert track_points[0].heart_rate == 115
        assert track_points[0].cadence == 80

    def test_unmatched_timestamps_left_alone(self) -> None:
        track_points = [
            TrackPoint(
                timestamp=1000,
                latitude=31.2,
                longitude=121.5,
                altitude_meters=None,
                speed_mps=None,
                distance_meters=None,
                heart_rate=None,
                cadence=None,
                raw_point={},
            ),
        ]
        samples = [
            ActivitySample(
                timestamp=9999,
                start_time=9999,
                end_time=9999,
                duration_seconds=1,
                heart_rate=150,
                cadence=90,
                speed_mps=None,
                distance_meters=None,
                altitude_meters=None,
                steps=None,
                calories=None,
                raw_sample={},
            ),
        ]

        merge_fds_samples_into_track_points(track_points, samples)

        assert track_points[0].heart_rate is None

    def test_empty_inputs(self) -> None:
        merge_fds_samples_into_track_points([], [])

    def test_distance_copied_to_matching_points(self) -> None:
        track_points = [_gps_point(1000), _gps_point(1001)]
        samples = [_distance_sample(1000, 1.0), _distance_sample(1001, 3.0)]

        merge_fds_samples_into_track_points(track_points, samples)

        assert [point.distance_meters for point in track_points] == [1.0, 3.0]

    def test_distance_not_overwritten(self) -> None:
        track_points = [_gps_point(1000, distance_meters=7.0)]
        samples = [_distance_sample(1000, 1.0)]

        merge_fds_samples_into_track_points(track_points, samples)

        assert track_points[0].distance_meters == 7.0


def _gps_point(timestamp: int, *, distance_meters: float | None = None) -> TrackPoint:
    return TrackPoint(
        timestamp=timestamp,
        latitude=31.2,
        longitude=121.5,
        altitude_meters=None,
        speed_mps=None,
        distance_meters=distance_meters,
        heart_rate=None,
        cadence=None,
        raw_point={},
    )


def _distance_sample(timestamp: int, distance_meters: float) -> ActivitySample:
    return ActivitySample(
        timestamp=timestamp,
        start_time=timestamp,
        end_time=timestamp,
        duration_seconds=1,
        heart_rate=None,
        cadence=None,
        speed_mps=None,
        distance_meters=distance_meters,
        altitude_meters=None,
        steps=None,
        calories=None,
        raw_sample={},
    )


def _make_activity() -> Activity:
    """Build the activity the table tests render."""
    return Activity(
        activity_id="sid:key:1",
        sid="sid",
        key="key",
        category="outdoor_run",
        sport_type=1,
        title="Run",
        start_time=1717200000,
        end_time=1717203600,
        duration_seconds=3600,
        distance_meters=10000,
        calories=700,
        steps=12000,
        sync_state="server",
        next_key=None,
        raw_record={},
        raw_report={},
    )


def test_render_activities_table_with_strava_matched() -> None:
    activities = [_make_activity()]
    result = render_activities_table(activities, strava_status={"sid:key:1": True})
    assert "Strava" in result
    assert "\u2713" in result


def test_render_activities_table_with_strava_not_matched() -> None:
    activities = [_make_activity()]
    result = render_activities_table(activities, strava_status={"sid:key:1": False})
    assert "Strava" in result
    assert "\u2717" in result


def test_render_activities_table_without_strava() -> None:
    activities = [_make_activity()]
    result = render_activities_table(activities)
    assert "Strava" not in result
