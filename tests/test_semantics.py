"""针对六条修复语义的行为测试（与契约测试分开，便于排查回归）。"""

import os
import urllib.parse

import pytest

import desktop.dlmgr as dlm


def test_speed_limit_applies_to_inflight_segments():
    result = dlm.dlm_speed_live(
        {
            "limit": 400,
            "segments": [{"id": "a", "speed": 250}, {"id": "b", "speed": 250}],
        }
    )
    assert result["total_speed"] <= 400
    assert result["overshoot"] is False
    # 两个分片都在途，配额被立刻重新分配，而不是沿用旧速率。
    assert [seg["speed"] for seg in result["segments"]] == [200, 200]
    assert all(seg["throttled"] for seg in result["segments"])


def test_speed_change_is_live_on_existing_limiter():
    limiter = dlm.SpeedLimiter(100)
    limiter.register("a", 80).register("b", 80)
    result = dlm.dlm_speed_live(limiter, 60)
    assert result["total_speed"] == 60
    assert result["limit"] == 60


def test_range_probe_resumes_only_with_support():
    resumed = dlm.dlm_range_probe(
        {
            "status": 206,
            "headers": {"Content-Range": "bytes 500-999/1000", "Accept-Ranges": "bytes"},
            "downloaded": 500,
        }
    )
    assert resumed["supports_range"] is True
    assert resumed["resume_from"] == 500
    assert resumed["restart"] is False

    restarted = dlm.dlm_range_probe({"status": 200, "headers": {}, "downloaded": 500})
    assert restarted["supports_range"] is False
    assert restarted["restart"] is True
    assert restarted["resume_from"] == 0
    # 不支持分段时不能继续显示旧进度。
    assert restarted["display_progress"] == 0
    assert restarted["reset_progress"] is True


def test_range_probe_treats_ignored_range_as_restart():
    result = dlm.dlm_range_probe(
        {
            "status": 200,
            "requested_range": "bytes=500-",
            "headers": {"Accept-Ranges": "none"},
            "downloaded": 500,
        }
    )
    assert result["supports_range"] is False
    assert result["restart"] is True


def test_callbacks_are_routed_by_task_id():
    seen = []

    def first(task_id, payload):
        seen.append(("first", task_id))

    def second(task_id, payload):
        seen.append(("second", task_id))

    result = dlm.dlm_callback_task(
        {
            "tasks": [{"id": "t1", "callback": first}, {"id": "t2", "callback": second}],
            "events": [{"task_id": "t2"}, {"task_id": "t1"}],
        }
    )
    assert seen == [("second", "t2"), ("first", "t1")]
    assert result["wrong_deliveries"] == 0
    assert [item["callback_id"] for item in result["deliveries"]] == ["second", "first"]


def test_callback_mismatch_is_flagged():
    def first(task_id, payload):
        pass

    result = dlm.dlm_callback_task(
        {
            "tasks": [{"id": "t1", "callback": first}, {"id": "t2"}],
            "events": [{"task_id": "t1", "callback_task_id": "t2"}],
        }
    )
    assert result["wrong_deliveries"] == 1


def test_progress_store_is_partitioned_per_task():
    result = dlm.dlm_callback_task(
        {
            "tasks": [{"id": "a"}, {"id": "b"}],
            "events": [
                {"type": "progress", "task_id": "a", "downloaded": 5, "total": 10},
                {"type": "progress", "task_id": "b", "downloaded": 3, "total": 10},
            ],
        }
    )
    assert result["store"]["a"]["downloaded"] == 5
    assert result["store"]["b"]["downloaded"] == 3


def test_open_encoding_keeps_unicode_path_intact():
    path = "/tmp/中文文件名 下载.zip"
    result = dlm.dlm_open_encoding(path)
    assert result["path"] == path
    assert result["truncated"] is False
    assert result["roundtrip_ok"] is True
    assert urllib.parse.unquote(result["encoded_name"]) == "中文文件名 下载.zip"
    assert result["uri"].startswith("file://")
    assert "%E4%B8%AD" in result["uri"]


def test_delete_removes_temp_files_and_reports_space(tmp_path):
    temp_dir = tmp_path / "task-1"
    temp_dir.mkdir()
    (temp_dir / "part0.bin").write_bytes(b"x" * 100)
    (temp_dir / "part1.bin").write_bytes(b"y" * 50)

    result = dlm.dlm_delete_files(
        {"task_id": "t1", "temp_dir": str(temp_dir), "tasks": [{"id": "t1"}, {"id": "t2"}]}
    )
    assert not temp_dir.exists()
    assert result["freed_bytes"] == 150
    assert result["removed_tasks"] == ["t1"]
    assert result["remaining_tasks"] == ["t2"]
    assert result["cleanup_complete"] is True


def test_delete_refuses_dangerous_paths(tmp_path):
    result = dlm.dlm_delete_files({"files": ["/"]})
    assert result["refused"] == ["/"]
    assert result["deleted"] == []


@pytest.mark.parametrize(
    "samples, expected",
    [
        ([10, 25, 18, 40], [10, 25, 25, 40]),
        ([(10, 100), (30, 100), (20, 100)], [10, 30, 30]),
        ([0, 5, 4, 9], [0, 5, 5, 9]),
    ],
)
def test_progress_is_monotonic(samples, expected):
    result = dlm.dlm_progress_monotonic(samples)
    assert result["values"] == expected
    assert result["monotonic"] is True


def test_progress_counts_regressions():
    result = dlm.dlm_progress_monotonic([10, 25, 18, 40, 30])
    assert result["downloaded"] == 40
    assert result["regressions"] == 2
    assert result["absorbed"] == [18, 30]


def test_replay_is_monotonic_and_completes():
    result = dlm.replay_dlmgr(
        [
            {"type": "start", "task_id": "x", "total": 100},
            {"type": "progress", "task_id": "x", "bytes": 40},
            {"type": "progress", "task_id": "x", "bytes": 20},
            {"type": "complete", "task_id": "x"},
        ]
    )
    task = result["tasks"][0]
    assert task["downloaded"] == 100
    assert task["status"] == "completed"
    # 事件里 40 之后又报了 20，重放的有效进度仍单调，回退被记录。
    assert result["monotonic"] is True
    assert result["regressions_observed"] == 1


def test_determinism_ignores_volatile_fields():
    assert dlm.determinism_dlmgr({"a": 1, "timestamp": 1})["digest"] == dlm.determinism_dlmgr(
        {"a": 1, "timestamp": 2}
    )["digest"]


def test_audit_flags_limit_overshoot():
    result = dlm.audit_dlmgr({"limit": 400, "total_speed": 800})
    codes = {finding["code"] for finding in result["findings"]}
    assert "limit_overshoot" in codes
    assert result["ok"] is False
