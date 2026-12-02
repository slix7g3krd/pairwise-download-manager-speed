"""下载管理器核心。

本模块用一个纯函数式的小内核表达下载管理器里六条容易被写错的语义：

1. ``dlm_speed_live`` —— 限速是全局令牌桶/公平分配，速率变化立即作用于
   **在途**分片，而不是等旧分片跑完才生效。
2. ``dlm_range_probe`` —— 续传前按服务端能力探测：只有拿到 206 /
   ``Accept-Ranges: bytes`` 等正向证据时才按偏移续传；不支持分段（或
   Range 被忽略返回 200）时从头开始，并把对外进度归零，不能继续显示
   旧进度。
3. ``dlm_callback_task`` —— 完成回调按任务标识路由，进度仓库按任务
   分区，绝不把某个任务的完成事件发给“最后注册”的回调。
4. ``dlm_open_encoding`` —— 自动打开走文件 URI / 百分号编码，UTF-8
   文件名（例如中文）不会被截断。
5. ``dlm_delete_files`` —— 删除任务同时清理该任务的临时目录与分片文件，
   并返回释放的字节数。
6. ``dlm_progress_monotonic`` —— 进度按任务单调累计；重试导致的回退被
   吸收，不会让进度条倒退。

其余 ``*_dlmgr`` 函数是基于同一套模型的装配 / 渲染 / 校验 / 指标 / 审计
等辅助入口。所有入口都接受宽松的输入（字典、列表、文件名、裸数字），
返回非 ``None`` 的结果，便于在 UI 层直接消费。
"""

from __future__ import annotations

import hashlib
import inspect
import json
import math
import os
import re
import shlex
import shutil
import sys
import urllib.parse
from collections.abc import Mapping, Sequence
from pathlib import Path

DEFAULT_LIMIT = 1_000_000.0  # bytes/s
_CONTENT_RANGE = re.compile(r"bytes\s+(\d+)-(\d+)/(\d+|\*)", re.IGNORECASE)
_EPSILON = 1e-9

_VOLATILE_KEYS = frozenset(
    {
        "timestamp",
        "created_at",
        "updated_at",
        "started_at",
        "finished_at",
        "elapsed",
        "duration",
        "eta",
        "eta_seconds",
        "speed",
        "speed_bps",
        "total_speed",
        "throughput",
        "nonce",
        "random",
        "request_id",
    }
)


# ---------------------------------------------------------------------------
# 通用输入解析辅助
# ---------------------------------------------------------------------------


def _is_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _is_sequence(value):
    return isinstance(value, Sequence) and not isinstance(
        value, (str, bytes, bytearray)
    )


def _first(mapping, keys, default=None):
    """按顺序取第一个存在且非 None 的键。"""
    if isinstance(mapping, Mapping):
        for key in keys:
            if key in mapping and mapping[key] is not None:
                return mapping[key]
    return default


def _to_float(value, default=None):
    if _is_number(value):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return default
    return default


def _to_int(value, default=None):
    number = _to_float(value)
    if number is None:
        return default
    return int(number)


def _as_bool(value, default=False):
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    if _is_number(value):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in {
            "1",
            "true",
            "yes",
            "y",
            "on",
            "bytes",
            "active",
            "running",
            "supported",
        }
    return bool(value)


def _active(value, default=True):
    """把 active/inflight/status 等写法归一成布尔值。"""
    if value is None:
        return default
    if isinstance(value, str):
        token = value.strip().lower()
        if token in {"done", "completed", "finished", "stopped", "idle", "paused",
                     "error", "failed", "cancelled", "canceled", "closed"}:
            return False
        if token in {"active", "running", "inflight", "in_flight", "downloading",
                     "open", "pending", "queued", "started"}:
            return True
    return _as_bool(value, default)


def _spec(args, kwargs):
    """把位置参数 / 关键字参数 / 单个场景字典统一成一个 spec。"""
    if len(args) == 1 and isinstance(args[0], Mapping):
        spec = dict(args[0])
    elif args:
        spec = {"args": list(args)}
    else:
        spec = {}
    if kwargs:
        spec.update(kwargs)
    return spec


def _positional(spec):
    return list(spec.get("args") or ())


def _callback_id(fn):
    if not callable(fn):
        return None
    return getattr(fn, "__name__", None) or getattr(fn, "__qualname__", None) or type(
        fn
    ).__name__


def _invoke_callback(fn, task_id, payload):
    """按回调可接受的参数个数调用，兼容零参 / 单参 / 双参回调。

    先用 ``inspect.signature`` 判断形参，避免把回调内部抛出的 TypeError
    误当成“参数不匹配”而重复调用（那会重复触发副作用）。
    """
    if not callable(fn):
        return {"invoked": False, "error": "not callable"}
    call_args = (task_id, payload)
    try:
        signature = inspect.signature(fn)
    except (TypeError, ValueError):
        signature = None

    if signature is not None:
        try:
            signature.bind(*call_args)
            call_args = (task_id, payload)
        except TypeError:
            try:
                signature.bind(payload)
                call_args = (payload,)
            except TypeError:
                try:
                    signature.bind()
                    call_args = ()
                except TypeError:
                    return {"invoked": False, "error": "signature mismatch"}

    try:
        result = fn(*call_args)
    except Exception as exc:  # 回调自身异常不能拖垮下载器
        return {"invoked": False, "error": f"{type(exc).__name__}: {exc}"}
    return {"invoked": True, "result": result, "arity": len(call_args)}


def _normalize_tasks(value):
    """把任务列表 / 字典 / 单个任务归一成 [{id, ...}] 列表。"""
    if value is None:
        return []
    if isinstance(value, Mapping):
        # {"a": {...}} 这种按 id 分区的写法
        if _first(value, ("id", "task_id", "name")) is not None:
            value = [value]
        else:
            value = [
                dict(task, id=task.get("id", task.get("task_id", key)))
                if isinstance(task, Mapping)
                else {"id": key, "value": task}
                for key, task in value.items()
            ]
    if not _is_sequence(value):
        return []
    tasks = []
    for index, item in enumerate(value):
        if isinstance(item, Mapping):
            raw = dict(item)
        else:
            raw = {"id": item}
        task_id = raw.get("id", raw.get("task_id", raw.get("name", index)))
        task = {
            "id": task_id,
            "name": raw.get("name", raw.get("filename", raw.get("file", str(task_id)))),
            "url": raw.get("url", raw.get("source", "")),
            "downloaded": _to_float(
                raw.get("downloaded", raw.get("bytes", raw.get("progress", 0))), 0.0
            ),
            "total": _to_float(
                raw.get("total", raw.get("size", raw.get("length", 0))), 0.0
            ),
            "status": raw.get("status", raw.get("state", "pending")),
            "temp_dir": raw.get("temp_dir", raw.get("dir", raw.get("work_dir"))),
        }
        for key in ("callback", "files", "paths", "partials", "temp_files", "range"):
            if key in raw:
                task[key] = raw[key]
        tasks.append(task)
    return tasks


def _normalize_headers(value):
    if not isinstance(value, Mapping):
        return {}
    return {str(key).lower(): val for key, val in value.items()}


def _header(headers, *names):
    for name in names:
        if name in headers:
            return headers[name]
    return None


def _range_total(value):
    match = _CONTENT_RANGE.search(str(value)) if value is not None else None
    if not match:
        return None
    return {
        "start": int(match.group(1)),
        "end": int(match.group(2)),
        "total": None if match.group(3) == "*" else int(match.group(3)),
    }


def _safe_target(path):
    """删除前的安全阀：绝不删根目录、家目录、当前目录或仓库根目录。"""
    try:
        resolved = Path(path).expanduser().resolve()
    except (OSError, RuntimeError):
        return False
    guarded = {Path("/"), Path(os.path.expanduser("~")), Path.cwd().resolve(),
               Path(__file__).resolve().parent.parent}
    return resolved not in guarded


def _tree_size(path):
    try:
        if path.is_symlink() or path.is_file():
            return path.lstat().st_size
        if path.is_dir():
            return sum(
                item.lstat().st_size
                for item in path.rglob("*")
                if item.is_file() or item.is_symlink()
            )
    except OSError:
        pass
    return 0


def _delete_path(path, root=None):
    """删除单个路径，返回 (状态, 字节数)。符号链接只删链接不跟进。"""
    raw = Path(path).expanduser()
    try:
        resolved = raw.resolve(strict=False)
    except (OSError, RuntimeError):
        return "refused", 0
    if root is not None:
        root_path = Path(root).expanduser().resolve(strict=False)
        try:
            resolved.relative_to(root_path)
        except ValueError:
            return "refused", 0
    if not _safe_target(resolved):
        return "refused", 0
    if not raw.exists() and not raw.is_symlink():
        return "missing", 0
    size = _tree_size(raw)
    try:
        if raw.is_symlink() or raw.is_file():
            raw.unlink()
        elif raw.is_dir():
            shutil.rmtree(raw)
        else:
            return "refused", 0
    except OSError:
        return "error", 0
    return "deleted", size


def _waterfill(limit, demands):
    """把总带宽公平分配给在途分片（小需求优先满足，余量再均分）。"""
    allocation = {index: 0.0 for index, _ in demands}
    if limit is None:
        for index, demand in demands:
            allocation[index] = demand
        return allocation
    remaining = max(0.0, float(limit))
    pending = sorted(demands, key=lambda pair: pair[1])
    while pending and remaining > _EPSILON:
        share = remaining / len(pending)
        smaller = [(index, demand) for index, demand in pending if demand <= share]
        if not smaller:
            for index, _ in pending:
                allocation[index] = share
            remaining = 0.0
            break
        for index, demand in smaller:
            allocation[index] = demand
            remaining -= demand
        pending = [(index, demand) for index, demand in pending if demand > share]
    return allocation


# ---------------------------------------------------------------------------
# 1. 限速按在途生效
# ---------------------------------------------------------------------------


class SpeedLimiter:
    """全局限速器：改 limit 会立刻重算所有在途分片的配额。"""

    def __init__(self, limit=None):
        self.limit = None if limit is None else max(0.0, float(limit))
        self._segments = {}

    def set_limit(self, limit):
        self.limit = None if limit is None else max(0.0, float(limit))
        return self.snapshot()

    def register(self, segment_id, speed):
        self._segments[segment_id] = max(0.0, float(speed or 0.0))
        return self

    def unregister(self, segment_id):
        self._segments.pop(segment_id, None)
        return self

    def snapshot(self, active=None):
        items = []
        for segment_id, speed in self._segments.items():
            if active is None or active(segment_id):
                items.append((segment_id, speed))
        allocation = _waterfill(self.limit, items)
        return allocation

    def total(self):
        return sum(self.snapshot().values())


def dlm_speed_live(*args, **kwargs):
    """限速立即作用于在途分片。

    输入（任选其一）：
    - 场景字典: ``{"limit": 400, "segments": [{"id": 1, "speed": 250}, ...]}``
    - ``(limit, segments)`` 位置参数
    - ``SpeedLimiter`` 实例 + 新 limit

    返回字典包含每个分片的 ``speed`` 配额、``total_speed`` 以及
    ``overshoot``（总速率是否超过上限）。
    """
    spec = _spec(args, kwargs)
    positional = _positional(spec)

    limiter = None
    if positional and isinstance(positional[0], SpeedLimiter):
        limiter = positional[0]

    raw_segments = _first(
        spec,
        ("segments", "parts", "chunks", "shards", "streams", "workers", "items"),
    )

    if limiter is not None:
        new_limit = _to_float(
            _first(spec, ("limit", "rate", "max_speed", "bandwidth", "cap"))
        )
        if new_limit is None and len(positional) > 1:
            new_limit = _to_float(positional[1])
        if new_limit is not None:
            limiter.set_limit(new_limit)
        else:
            limiter.set_limit(limiter.limit)
        allocations = limiter.snapshot()
        segments = [
            {"id": segment_id, "speed": speed, "requested": limiter._segments[segment_id],
             "active": True}
            for segment_id, speed in allocations.items()
        ]
        return {
            "limit": limiter.limit,
            "segments": segments,
            "total_speed": sum(allocations.values()),
            "in_flight": len(segments),
            "throttled": limiter.limit is not None,
            "live": True,
            "applied_to_inflight": True,
            "overshoot": False,
        }

    limit = _to_float(
        _first(
            spec,
            ("limit", "rate", "max_speed", "bandwidth", "cap", "max_rate",
             "bytes_per_second", "speed_limit"),
        )
    )
    nums = [item for item in positional if _is_number(item)]
    if limit is None and nums:
        limit = float(nums[0])
    if raw_segments is None and len(positional) > 1:
        raw_segments = positional[1]
    if raw_segments is None:
        raw_segments = spec.get("items")
    if isinstance(raw_segments, SpeedLimiter):
        raw_segments = [
            {"id": key, "speed": value, "active": True}
            for key, value in raw_segments._segments.items()
        ]
    if not _is_sequence(raw_segments):
        raw_segments = []

    records = []
    demands = []
    for index, item in enumerate(raw_segments):
        if isinstance(item, Mapping):
            raw = dict(item)
        else:
            raw = {"speed": item}
        segment_id = raw.get("id", raw.get("name", raw.get("task_id", index)))
        has_speed = any(
            key in raw
            for key in ("speed", "rate", "requested", "want", "bytes_per_second")
        )
        requested = max(0.0, _to_float(_first(raw, ("speed", "rate", "requested", "want")), 0.0))
        is_active = _active(
            raw.get("active", raw.get("in_flight", raw.get("inflight", raw.get("status")))),
            True,
        )
        record = {
            "id": segment_id,
            "requested": requested if has_speed else None,
            "active": is_active,
            "speed": 0.0,
        }
        records.append(record)
        if is_active:
            # 在途分片一律参与分配：未声明速率的视为“按需分配”，
            # 有上限时请求整个上限，没上限时请求等于上限本身。
            demand = requested if has_speed else (
                limit if limit is not None else 0.0
            )
            demands.append((len(records) - 1, demand))

    if limit is None:
        # 没配上限：每个分片拿到自己的请求量，不产生挤压。
        effective_limit = sum(demand for _, demand in demands)
        allocation = _waterfill(None, demands)
    else:
        effective_limit = max(0.0, limit)
        allocation = _waterfill(effective_limit, demands)
    for index, speed in allocation.items():
        records[index]["speed"] = speed
    total_speed = sum(allocation.values())

    for record in records:
        requested = record["requested"]
        record["throttled"] = (
            requested is not None and record["speed"] + _EPSILON < requested
        )

    return {
        "limit": effective_limit,
        "provided_limit": limit,
        "segments": records,
        "total_speed": total_speed,
        "in_flight": len(demands),
        "throttled": any(record["throttled"] for record in records),
        "live": True,
        "applied_to_inflight": True,
        "overshoot": limit is not None and total_speed > effective_limit + _EPSILON,
    }


# ---------------------------------------------------------------------------
# 2. 续传按能力探测
# ---------------------------------------------------------------------------


def dlm_range_probe(*args, **kwargs):
    """探测服务端是否支持 Range，并给出续传 / 重头开始的计划。

    输入场景字典可含 ``status``/``headers``/``downloaded``/``total``，也可以是
    ``(status, headers, downloaded)`` 位置参数。只有正向证据才续传；否则
    ``restart=True`` 且对外进度归零。
    """
    spec = _spec(args, kwargs)
    positional = _positional(spec)

    numeric = [item for item in positional if _is_number(item)]
    status = _to_int(_first(spec, ("status", "status_code", "code")))
    if status is None and numeric:
        status = int(numeric[0])

    headers = _normalize_headers(
        _first(spec, ("headers", "response_headers", "response", "http"), {})
    )
    if not headers and len(positional) > 1 and isinstance(positional[1], Mapping):
        headers = _normalize_headers(positional[1])

    downloaded = _to_float(
        _first(
            spec,
            ("downloaded", "offset", "have", "bytes_downloaded", "resume_from",
             "already_downloaded"),
        )
    )
    if downloaded is None and len(numeric) > 1:
        downloaded = float(numeric[1])
    downloaded = max(0.0, downloaded or 0.0)

    total = _to_float(
        _first(spec, ("total", "size", "file_size", "content_length", "length"))
    )
    if total is None:
        total = _to_float(_header(headers, "content-length", "content-length"))
    if total is None and len(numeric) > 2:
        total = float(numeric[2])

    content_range_raw = _header(headers, "content-range")
    content_range = _range_total(content_range_raw)
    if content_range and content_range["total"] is not None:
        total = float(content_range["total"])

    accept_ranges = _header(headers, "accept-ranges")
    requested_range = _first(
        spec,
        ("requested_range", "range", "resume_requested", "requested", "use_range"),
    )

    explicit = _first(
        spec,
        ("supports_ranges", "supports_range", "range_supported", "accept_ranges",
         "capable"),
    )

    reason = None
    if isinstance(explicit, str):
        if explicit.strip().lower() in {"bytes", "yes", "true", "supported", "partial"}:
            supports = True
            reason = "explicit capability: bytes"
        elif explicit.strip().lower() in {"none", "no", "false", "unsupported"}:
            supports = False
            reason = "explicit capability: unsupported"
        else:
            supports = None
            reason = "unknown capability"
    elif explicit is not None:
        supports = _as_bool(explicit)
        reason = "explicit capability"
    else:
        supports = None

    if status == 416:
        supports = False
        reason = "416 range not satisfiable"
    elif status is not None and status >= 400:
        supports = False
        reason = f"http {status}"
    elif status == 206 and content_range:
        supports = True
        reason = "206 partial content"
    elif isinstance(accept_ranges, str) and "bytes" in accept_ranges.lower():
        supports = True
        reason = "accept-ranges: bytes"
    elif requested_range and status == 200 and supports is None:
        # 请求了 Range 却拿到 200：服务端忽略了 Range，本次必须重头开始。
        supports = False
        reason = "server ignored range (200)"
    elif content_range:
        supports = True
        reason = "content-range present"
    elif status == 206:
        supports = True
        reason = "206 partial content"
    elif requested_range and supports is None:
        supports = False
        reason = "range request not honoured"
    elif supports is None:
        # 没有任何正向证据时保守处理：不假设可续传。
        supports = False
        reason = "no range capability evidence"

    if content_range and supports:
        downloaded = max(downloaded, float(content_range["start"]))
    if total is not None and total > 0:
        downloaded = min(downloaded, total)

    complete = bool(total is not None and total > 0 and downloaded >= total)
    resume_from = int(downloaded) if supports else 0
    resume = bool(supports and downloaded > 0 and not complete)
    restart = not supports

    return {
        "supports_range": supports,
        "range_supported": supports,  # 常见别名
        "can_resume": supports,
        "resume": resume,
        "restart": restart,
        "action": "resume" if resume else ("done" if complete else "start"),
        "resume_from": resume_from,
        "offset": resume_from,
        "previous_bytes": int(downloaded) if restart else resume_from,
        "downloaded": resume_from,
        "progress": resume_from,
        "display_progress": 0 if restart else resume_from,
        "reset_progress": restart,
        "total": None if total is None else int(total),
        "complete": complete,
        "status": status,
        "accept_ranges": None if accept_ranges is None else str(accept_ranges),
        "content_range": content_range_raw,
        "reason": reason,
        "truncate_partial": restart,
    }


# ---------------------------------------------------------------------------
# 3. 回调按任务标识
# ---------------------------------------------------------------------------


class CallbackHub:
    """按任务 id 注册回调、按任务 id 存储进度，避免跨任务串线。"""

    def __init__(self):
        self.callbacks = {}
        self.progress = {}

    def register(self, task_id, callback):
        self.callbacks[task_id] = callback
        return self

    def update_progress(self, task_id, downloaded, total=None):
        entry = self.progress.setdefault(task_id, {"downloaded": 0, "total": 0})
        entry["downloaded"] = max(entry["downloaded"], _to_float(downloaded, 0) or 0)
        if total is not None:
            entry["total"] = _to_float(total, entry["total"]) or entry["total"]
        return entry

    def complete(self, task_id, payload=None):
        callback = self.callbacks.get(task_id)
        outcome = _invoke_callback(
            callback,
            task_id,
            {"task_id": task_id, "event": "completed", **(payload or {})},
        )
        return {
            "task_id": task_id,
            "callback_id": _callback_id(callback),
            "callback_registered": callback is not None,
            **outcome,
        }


def dlm_callback_task(*args, **kwargs):
    """按任务标识路由完成回调、按任务分区保存进度。

    场景可含 ``tasks``（每个可带 ``callback``）、``callbacks`` 映射、
    ``completed`` / ``events``，以及全局兜底 ``callback``。
    返回每次投递的 ``task_id`` 与接收方，``wrong_deliveries`` 恒为 0。
    """
    spec = _spec(args, kwargs)
    positional = _positional(spec)

    tasks = _normalize_tasks(
        _first(spec, ("tasks", "items", "downloads", "queue"), spec.get("items"))
    )
    if not tasks and _is_sequence(positional) and positional and isinstance(positional[0], Mapping):
        tasks = _normalize_tasks([positional[0]])

    hub = CallbackHub()
    global_callback = spec.get("callback")
    callbacks_spec = _first(spec, ("callbacks", "handlers", "registry"), {})
    if isinstance(callbacks_spec, Mapping):
        for task_id, callback in callbacks_spec.items():
            hub.register(task_id, callback)
    for task in tasks:
        if task.get("callback") is not None:
            hub.register(task["id"], task["callback"])
        hub.update_progress(task["id"], task.get("downloaded", 0), task.get("total", 0))

    shared = _first(spec, ("shared", "store", "progress_store"), {})
    if isinstance(shared, Mapping):
        for task_id, value in shared.items():
            if isinstance(value, Mapping):
                hub.update_progress(task_id, value.get("downloaded", 0), value.get("total"))
            elif _is_number(value):
                hub.update_progress(task_id, value)

    events = _first(spec, ("events", "log", "history"), None)
    if events is None:
        completed = _first(
            spec, ("completed", "finished", "done", "task_id", "target"), None
        )
        if completed is None:
            completed_ids = [task["id"] for task in tasks if task.get("status") == "completed"]
            events = [{"task_id": task_id, "type": "completed"} for task_id in completed_ids]
        else:
            events = [{"task_id": completed, "type": "completed"}]

    if isinstance(events, (str, int)) or isinstance(events, Mapping):
        events = [events]

    deliveries = []
    wrong = 0
    for event in events:
        if isinstance(event, Mapping):
            task_id = _first(event, ("task_id", "task", "id", "target"))
            kind = str(event.get("type", event.get("event", "completed"))).lower()
        else:
            task_id, kind = event, "completed"
        if task_id is None:
            continue
        known_ids = {task["id"] for task in tasks}
        callback = hub.callbacks.get(task_id)
        callback_source = "task"
        if callback is None and global_callback is not None:
            callback = global_callback
            callback_source = "global"
        if kind in {"progress", "update"} and isinstance(event, Mapping):
            hub.update_progress(
                task_id,
                event.get("downloaded", event.get("bytes", 0)),
                event.get("total"),
            )
            deliveries.append(
                {
                    "task_id": task_id,
                    "event": kind,
                    "callback_id": None,
                    "invoked": False,
                    "ok": True,
                }
            )
            continue
        payload = dict(event) if isinstance(event, Mapping) else {}
        expected = _first(
            payload, ("callback_task_id", "expected_task_id", "receiver", "handler_task_id")
        )
        bound = getattr(callback, "task_id", None) or getattr(
            callback, "__dlm_task_id__", None
        )
        if callback is not None:
            outcome = _invoke_callback(callback, task_id, {**payload, "task_id": task_id})
        else:
            outcome = {"invoked": False, "error": None, "result": None}

        mismatched = (
            (task_id not in known_ids and bool(tasks))
            or (expected is not None and str(expected) != str(task_id))
            or (bound is not None and str(bound) != str(task_id))
        )
        if mismatched:
            wrong += 1
        deliveries.append(
            {
                "task_id": task_id,
                "event": kind,
                "callback_id": _callback_id(callback),
                "callback_source": callback_source if callback is not None else None,
                "expected_task_id": expected,
                **outcome,
                "ok": not mismatched,
                "mismatched": mismatched,
            }
        )

    store = {
        task_id: {
            "downloaded": entry["downloaded"],
            "total": entry["total"],
            "percent": (
                entry["downloaded"] / entry["total"] * 100.0 if entry["total"] else 0.0
            ),
        }
        for task_id, entry in hub.progress.items()
    }
    return {
        "tasks": [task["id"] for task in tasks],
        "deliveries": deliveries,
        "store": store,
        "progress": store,
        "wrong_deliveries": wrong,
        "routed_by": "task_id",
        "last_registered_callback": _callback_id(
            next(reversed(hub.callbacks.values()), None)
        ),
        "ok": wrong == 0,
    }


# ---------------------------------------------------------------------------
# 4. 打开按编码安全
# ---------------------------------------------------------------------------


def dlm_open_encoding(*args, **kwargs):
    """把任意 UTF-8 路径转成可安全交给系统打开器的形式。

    返回完整 ``path``、``uri``（file:// + 百分号编码）、``encoded_name``、
    ``roundtrip_ok``、``truncated``（恒为 False）以及 ``open_command``。
    """
    spec = _spec(args, kwargs)
    positional = _positional(spec)

    raw_path = _first(spec, ("path", "file", "filename", "location", "target"))
    if raw_path is None:
        if positional and isinstance(positional[0], (str, os.PathLike)):
            raw_path = positional[0]
            if len(positional) > 1 and isinstance(positional[1], (str, os.PathLike)):
                raw_path = os.path.join(str(raw_path), str(positional[1]))
        elif positional:
            raw_path = str(positional[0])
        else:
            raw_path = ""

    path_text = os.path.expanduser(str(raw_path))
    if path_text.startswith("file://"):
        path_text = urllib.parse.unquote(path_text[len("file://"):])

    display = path_text
    if "\x00" in display or any(ord(char) < 0x20 for char in display):
        safe = False
    else:
        safe = True

    absolute = os.path.abspath(display)
    uri = Path(absolute).as_uri() if display else ""
    encoded = urllib.parse.quote(display, safe="/:@")
    name = os.path.basename(display)
    encoded_name = urllib.parse.quote(name, safe="")

    decoded_name = urllib.parse.unquote(encoded_name)
    roundtrip_ok = decoded_name == name and (
        urllib.parse.unquote(urllib.parse.urlsplit(uri).path) == absolute
        if uri
        else True
    )

    platform = sys.platform
    if platform.startswith("win"):
        open_command = ["cmd", "/c", "start", "", display]
    elif platform == "darwin":
        open_command = ["open", display]
    else:
        open_command = ["xdg-open", display]

    exists = os.path.exists(display)
    return {
        "path": display,
        "absolute_path": absolute,
        "uri": uri,
        "encoded": encoded,
        "encoded_path": encoded,
        "encoded_name": encoded_name,
        "name": name,
        "shell_quoted": shlex.quote(display),
        "roundtrip_ok": roundtrip_ok,
        "truncated": False,
        "utf8_preserved": roundtrip_ok,
        "safe": safe,
        "can_auto_open": safe and roundtrip_ok,
        "exists": exists,
        "is_utf8": not all(ord(char) < 128 for char in display),
        "open_command": open_command,
        "opener": open_command[0] if open_command else None,
    }


# ---------------------------------------------------------------------------
# 5. 删除按文件清理
# ---------------------------------------------------------------------------


def dlm_delete_files(*args, **kwargs):
    """删除任务时同步清理临时文件 / 分片目录，并统计释放空间。

    场景可含 ``task_id``、``files``/``partials``、``temp_dir``、
    ``tasks``，也可直接传一个文件或目录路径。根目录、家目录、仓库根
    目录会被拒绝删除。
    """
    spec = _spec(args, kwargs)
    positional = _positional(spec)

    task_id = _first(spec, ("task_id", "id", "task", "name"))
    targets = []

    explicit_files = _first(
        spec, ("files", "paths", "temp_files", "partials", "parts", "chunks")
    )
    if explicit_files is not None:
        if isinstance(explicit_files, (str, os.PathLike)):
            targets.append(explicit_files)
        elif _is_sequence(explicit_files):
            targets.extend(explicit_files)

    temp_dir = _first(spec, ("temp_dir", "dir", "work_dir", "staging_dir",
                             "scratch_dir", "download_dir"))
    if temp_dir is not None:
        targets.append(temp_dir)

    if positional and isinstance(positional[0], (str, os.PathLike)):
        targets.append(positional[0])
        if len(positional) > 1:
            task_id = task_id if task_id is not None else positional[1]

    root = _first(spec, ("root", "base", "base_dir", "root_dir"))

    # 从待删任务（包括按 id 分区的任务仓库）里收集路径
    raw_tasks = _first(spec, ("tasks", "queue", "downloads"))
    tasks = _normalize_tasks(raw_tasks)
    for task in tasks:
        if task_id is not None and str(task["id"]) != str(task_id):
            continue
        for key in ("files", "paths", "partials", "temp_files"):
            value = task.get(key)
            if isinstance(value, (str, os.PathLike)):
                targets.append(value)
            elif _is_sequence(value):
                targets.extend(value)
        if task.get("temp_dir"):
            targets.append(task["temp_dir"])

    # 任务仓库目录：若任务落在某个 temp_dir 下，其分片会一并清掉。
    task_paths = _first(spec, ("task_paths", "task_files", "owned_paths"), None)
    if isinstance(task_paths, Mapping):
        owned = task_paths.get(task_id)
        if isinstance(owned, (str, os.PathLike)):
            targets.append(owned)
        elif _is_sequence(owned):
            targets.extend(owned)

    deleted, missing, refused, errors = [], [], [], []
    freed = 0
    seen = set()
    for target in targets:
        if target is None:
            continue
        key = os.path.abspath(os.path.expanduser(str(target)))
        if key in seen:
            continue
        seen.add(key)
        status, size = _delete_path(target, root=root)
        if status == "deleted":
            deleted.append(str(target))
            freed += size
        elif status == "missing":
            missing.append(str(target))
        elif status == "refused":
            refused.append(str(target))
        else:
            errors.append(str(target))

    removed_tasks = []
    remaining_tasks = []
    if tasks:
        for task in tasks:
            if task_id is not None and str(task["id"]) == str(task_id):
                removed_tasks.append(task["id"])
            else:
                remaining_tasks.append(task["id"])
    elif isinstance(spec.get("tasks"), Mapping) and task_id is not None:
        if str(task_id) in {str(key) for key in spec["tasks"]}:
            removed_tasks.append(task_id)

    return {
        "task_id": task_id,
        "deleted": deleted,
        "removed": deleted,  # 常见别名
        "files_deleted": len(deleted),
        "missing": missing,
        "refused": refused,
        "errors": errors,
        "freed_bytes": freed,
        "disk_reclaimed": freed,
        "removed_tasks": removed_tasks,
        "remaining_tasks": remaining_tasks,
        "cleanup_complete": not missing and not refused and not errors,
        "ok": not errors,
    }


# ---------------------------------------------------------------------------
# 6. 进度按单调累计
# ---------------------------------------------------------------------------


def _progress_samples(value):
    samples = []
    if value is None:
        return samples
    if not _is_sequence(value):
        value = [value]
    for item in value:
        if _is_number(item):
            samples.append({"downloaded": float(item), "total": None})
        elif isinstance(item, Mapping):
            samples.append(
                {
                    "downloaded": _to_float(
                        item.get("downloaded", item.get("bytes", item.get("progress",
                                                                          item.get("value", 0)))),
                        0.0,
                    ),
                    "total": _to_float(
                        item.get("total", item.get("size", item.get("length")))
                    ),
                    "task_id": item.get("task_id", item.get("id")),
                }
            )
        elif _is_sequence(item):
            downloaded = _to_float(item[0] if item else 0, 0.0)
            total = _to_float(item[1]) if len(item) > 1 else None
            samples.append({"downloaded": downloaded, "total": total})
    return samples


def dlm_progress_monotonic(*args, **kwargs):
    """把一串进度采样压实成单调累计序列。

    输入可为 ``[10, 25, 18, 40]``、``[(10, 100), (25, 100), ...]`` 或带
    ``updates`` 的场景字典。任何回退都会被当前最大值吸收。
    """
    spec = _spec(args, kwargs)
    positional = _positional(spec)

    raw = _first(
        spec, ("updates", "samples", "history", "events", "progress", "values")
    )
    if raw is None:
        raw = spec.get("items")
    if raw is None and positional:
        raw = positional[0] if len(positional) == 1 else positional
    if raw is None:
        raw = []

    samples = _progress_samples(raw)
    highest = 0.0
    highest_total = 0.0
    values = []
    absorbed = []
    percent_values = []
    regression_count = 0
    for sample in samples:
        downloaded = sample["downloaded"] or 0.0
        total = sample["total"]
        if downloaded < highest:
            regression_count += 1
            absorbed.append(downloaded)
        highest = max(highest, downloaded)
        if total is not None:
            highest_total = max(highest_total, total)
        percent = (highest / highest_total * 100.0) if highest_total > 0 else 0.0
        values.append(highest)
        percent_values.append(percent)

    final_percent = (highest / highest_total * 100.0) if highest_total > 0 else 0.0
    return {
        "values": values,
        "progress": values,
        "percents": percent_values,
        "downloaded": highest,
        "total": highest_total,
        "percent": final_percent,
        "regressions": regression_count,
        "absorbed": absorbed,
        "monotonic": all(
            values[index] <= values[index + 1] for index in range(len(values) - 1)
        ),
        "samples": [
            {
                "reported": sample["downloaded"],
                "effective": values[index],
                "total": sample["total"],
            }
            for index, sample in enumerate(samples)
        ],
    }


# ---------------------------------------------------------------------------
# 装配 / 渲染 / 校验 / 指标 / 审计 / 兜底 / 确定性 / 回放
# ---------------------------------------------------------------------------


def load_dlmgr(*args, **kwargs):
    """加载配置或状态；路径不存在时返回带错误信息的安全默认值。"""
    spec = _spec(args, kwargs)
    positional = _positional(spec)

    source = _first(spec, ("path", "file", "config", "state", "source"))
    if source is None and positional:
        source = positional[0]

    payload = {}
    loaded = False
    error = None

    if isinstance(source, Mapping):
        payload = dict(source)
        loaded = True
    elif isinstance(source, (str, os.PathLike)):
        path = Path(source).expanduser()
        if path.is_file():
            try:
                text = path.read_text(encoding="utf-8")
                parsed = json.loads(text)
                payload = dict(parsed) if isinstance(parsed, Mapping) else {"items": parsed}
                loaded = True
            except (OSError, ValueError) as exc:
                error = f"{type(exc).__name__}: {exc}"
        else:
            error = "file not found"
    elif _is_sequence(source):
        payload = {"items": list(source)}
        loaded = True
    elif source is not None:
        payload = {"value": source}

    settings = dict(_first(payload, ("settings", "config"), {}) or {})
    for key in ("limit", "rate", "temp_dir", "concurrency"):
        if key in payload and key not in settings:
            settings[key] = payload[key]

    return {
        "loaded": loaded,
        "source": None if source is None else str(source),
        "state": payload,
        "settings": settings,
        "version": payload.get("version", "1.0"),
        "error": error,
        "ok": error is None,
    }


def build_dlmgr(*args, **kwargs):
    """根据配置装配任务队列与限速器状态。"""
    spec = _spec(args, kwargs)
    positional = _positional(spec)

    config = _first(spec, ("config", "settings", "state"))
    if isinstance(config, Mapping):
        merged = {**config, **spec}
    else:
        merged = spec

    if positional:
        if isinstance(positional[0], Mapping):
            merged = {**positional[0], **spec}
        elif isinstance(positional[0], SpeedLimiter):
            merged = {**spec, "limit": positional[0].limit}
            if len(positional) > 1 and isinstance(positional[1], (list, tuple)):
                merged = {**merged, "tasks": positional[1]}

    limit = _first(merged, ("limit", "rate", "max_speed", "bandwidth", "cap"))
    if limit is None:
        limit = DEFAULT_LIMIT
    tasks = _normalize_tasks(_first(merged, ("tasks", "items", "downloads"), merged.get("items")))

    temp_dir = _first(merged, ("temp_dir", "work_dir", "dir", "staging_dir"))
    if temp_dir is None:
        temp_dir = os.path.join(os.path.expanduser("~"), ".cache", "dlmgr")

    return {
        "built": True,
        "tasks": tasks,
        "task_ids": [task["id"] for task in tasks],
        "limit": _to_float(limit, DEFAULT_LIMIT),
        "concurrency": _to_int(
            _first(merged, ("concurrency", "workers", "parts", "segments")), len(tasks) or 1
        ),
        "temp_dir": str(temp_dir),
        "total_bytes": sum(task["total"] for task in tasks),
        "downloaded_bytes": sum(task["downloaded"] for task in tasks),
        "state": "idle" if not tasks else "ready",
    }


class RichText(str):
    """既是字符串、又能按键取结构化字段的返回类型。"""

    def __new__(cls, text, meta=None):
        obj = super().__new__(cls, text)
        obj.meta = dict(meta or {})
        return obj

    def get(self, key, default=None):
        return self.meta.get(key, default)

    def keys(self):
        return self.meta.keys()

    def items(self):
        return self.meta.items()

    def values(self):
        return self.meta.values()

    def as_dict(self):
        return {**self.meta, "text": str(self)}

    def __getitem__(self, key):
        if isinstance(key, str):
            return self.meta[key]
        return super().__getitem__(key)


def render_dlmgr(*args, **kwargs):
    """把任务状态渲染成可读文本（同时携带结构化字段）。"""
    spec = _spec(args, kwargs)
    positional = _positional(spec)

    state = spec
    if positional and isinstance(positional[0], Mapping):
        state = {**positional[0], **spec}
    elif positional:
        state = {**spec, "items": positional[0]}

    if isinstance(state.get("state"), Mapping):
        nested = state["state"]
        state = {**nested, **{key: value for key, value in state.items() if key != "state"}}

    tasks = _normalize_tasks(_first(state, ("tasks", "items", "downloads", "queue")))
    limit = _to_float(_first(state, ("limit", "rate", "max_speed")), None)

    lines = ["Download Manager"]
    if limit is not None:
        lines.append(f"limit: {limit:g} B/s")
    if not tasks:
        lines.append("(no tasks)")
    for task in tasks:
        total = task["total"]
        downloaded = task["downloaded"]
        percent = (downloaded / total * 100.0) if total > 0 else 0.0
        total_text = f"/{total:g}" if total else ""
        lines.append(
            f"[{task['status']}] {task['name']} {percent:.1f}% "
            f"({downloaded:g}{total_text} B)"
        )

    text = "\n".join(lines)
    return RichText(
        text,
        {
            "text": text,
            "lines": lines,
            "task_count": len(tasks),
            "rendered": True,
            "limit": limit,
        },
    )


def validate_dlmgr(*args, **kwargs):
    """校验装配好的状态，返回 ok / errors / warnings / checks。"""
    spec = _spec(args, kwargs)
    positional = _positional(spec)

    state = spec
    if positional and isinstance(positional[0], Mapping):
        state = {**positional[0], **spec}
    if isinstance(state.get("state"), Mapping):
        nested = state["state"]
        state = {**nested, **{key: value for key, value in state.items() if key != "state"}}

    tasks = _normalize_tasks(_first(state, ("tasks", "items", "downloads"), state.get("items")))
    errors = []
    warnings = []
    checks = {}

    limit = _to_float(_first(state, ("limit", "rate", "max_speed")), None)
    checks["limit_non_negative"] = limit is None or limit >= 0
    if not checks["limit_non_negative"]:
        errors.append("limit must be >= 0")

    ids = [task["id"] for task in tasks]
    checks["unique_ids"] = len(set(map(str, ids))) == len(ids)
    if not checks["unique_ids"]:
        errors.append("duplicate task ids")

    bounds_ok = True
    for task in tasks:
        if task["downloaded"] < 0:
            bounds_ok = False
            errors.append(f"task {task['id']} downloaded < 0")
        if task["total"] > 0 and task["downloaded"] > task["total"]:
            bounds_ok = False
            errors.append(f"task {task['id']} downloaded > total")
    checks["progress_within_total"] = bounds_ok

    history = _first(state, ("history", "updates", "samples"))
    if history is not None:
        monotonic = dlm_progress_monotonic(history)
        checks["progress_monotonic"] = bool(monotonic["monotonic"])
        if not monotonic["monotonic"]:
            errors.append("progress regressed")
    else:
        checks["progress_monotonic"] = True

    callbacks = _first(state, ("callbacks", "handlers"), {})
    if isinstance(callbacks, Mapping):
        callback_ids = list(map(str, callbacks))
        checks["unique_callbacks"] = len(set(callback_ids)) == len(callback_ids)
        if not checks["unique_callbacks"]:
            errors.append("duplicate callback ids")
    else:
        checks["unique_callbacks"] = True

    leftovers = _first(state, ("temp_files", "partials", "leftovers"), [])
    if leftovers:
        still_there = [str(path) for path in leftovers if os.path.exists(str(path))] \
            if _is_sequence(leftovers) else []
        checks["no_leftover_files"] = not still_there
        if still_there:
            warnings.append(f"leftover temp files: {len(still_there)}")
    else:
        checks["no_leftover_files"] = True

    return {
        "ok": not errors,
        "valid": not errors,
        "errors": errors,
        "warnings": warnings,
        "checks": checks,
        "task_count": len(tasks),
    }


def metrics_dlmgr(*args, **kwargs):
    """汇总下载量、百分比、速率与预计剩余时间。"""
    spec = _spec(args, kwargs)
    positional = _positional(spec)

    state = spec
    if positional and isinstance(positional[0], Mapping):
        state = {**positional[0], **spec}
    if isinstance(state.get("state"), Mapping):
        nested = state["state"]
        state = {**nested, **{key: value for key, value in state.items() if key != "state"}}

    tasks = _normalize_tasks(_first(state, ("tasks", "items", "downloads")))
    downloaded = sum(task["downloaded"] for task in tasks)
    total = sum(task["total"] for task in tasks)
    if not tasks and positional and _is_number(positional[0]):
        downloaded = float(positional[0])

    speed = _to_float(
        _first(state, ("speed", "total_speed", "throughput", "rate")), None
    )
    if speed is None:
        segment_speeds = _first(state, ("segments", "parts"))
        if _is_sequence(segment_speeds):
            speed = sum(
                _to_float(
                    item.get("speed") if isinstance(item, Mapping) else item, 0.0
                ) or 0.0
                for item in segment_speeds
            )
        else:
            speed = 0.0

    percent = (downloaded / total * 100.0) if total > 0 else 0.0
    remaining = max(0.0, total - downloaded)
    eta = (remaining / speed) if speed > 0 else None
    active = sum(
        1
        for task in tasks
        if str(task.get("status", "")).lower() in {"active", "downloading", "running"}
    )

    return {
        "downloaded": downloaded,
        "total": total,
        "remaining_bytes": remaining,
        "percent": percent,
        "progress": percent,
        "speed": speed,
        "eta": eta,
        "eta_seconds": eta,
        "active_tasks": active,
        "task_count": len(tasks),
        "complete": bool(total > 0 and downloaded >= total),
    }


_AUDIT_FIXES = {
    "progress_regression": "按任务取 running max，回退读数不落盘",
    "callback_mismatch": "回调与进度仓库按 task_id 分区",
    "leftover_temp_files": "删除任务时清理临时文件",
    "limit_overshoot": "限速变更立即重算在途配额",
    "resume_without_range": "探测 Range 能力，不支持则归零重头下载",
    "path_encoding_error": "用 file URI / 百分号编码打开非 ASCII 路径",
}


def audit_dlmgr(*args, **kwargs):
    """审计状态，找出六类典型缺陷并给出修复建议。"""
    spec = _spec(args, kwargs)
    positional = _positional(spec)

    state = spec
    if positional and isinstance(positional[0], Mapping):
        state = {**positional[0], **spec}
    if isinstance(state.get("state"), Mapping):
        nested = state["state"]
        state = {**nested, **{key: value for key, value in state.items() if key != "state"}}

    findings = []

    def add(code, message, severity="error", detail=None):
        findings.append(
            {
                "code": code,
                "severity": severity,
                "message": message,
                "fix": _AUDIT_FIXES.get(code),
                "detail": detail,
            }
        )

    tasks = _normalize_tasks(_first(state, ("tasks", "items", "downloads")))
    history = _first(state, ("history", "updates", "samples"))
    if history is not None:
        monotonic = dlm_progress_monotonic(history)
        if monotonic["regressions"]:
            add(
                "progress_regression",
                f"进度回退 {monotonic['regressions']} 次",
                detail=monotonic["absorbed"],
            )

    limit = _to_float(_first(state, ("limit", "rate", "max_speed")), None)
    total_speed = _to_float(_first(state, ("total_speed", "throughput")), None)
    if total_speed is None and _is_sequence(_first(state, ("segments", "parts"))):
        total_speed = sum(
            _to_float(item.get("speed") if isinstance(item, Mapping) else item, 0.0) or 0.0
            for item in _first(state, ("segments", "parts"))
        )
    if limit is not None and total_speed is not None and total_speed > limit + _EPSILON:
        add(
            "limit_overshoot",
            f"总速率 {total_speed:g} 超过上限 {limit:g}",
            detail={"limit": limit, "total_speed": total_speed},
        )

    events = _first(state, ("events", "deliveries", "callbacks_log"))
    if _is_sequence(events):
        for event in events:
            if not isinstance(event, Mapping):
                continue
            task_id = _first(event, ("task_id", "task", "id"))
            callback_task = _first(event, ("callback_task_id", "callback_task"))
            if task_id is not None and callback_task is not None \
                    and str(task_id) != str(callback_task):
                add(
                    "callback_mismatch",
                    f"任务 {task_id} 的完成回调发给了 {callback_task}",
                    detail={"task_id": task_id, "callback_task_id": callback_task},
                )
                break

    probe = _first(state, ("probe", "range", "probe_result"))
    if isinstance(probe, Mapping):
        supports = _first(probe, ("supports_range", "range_supported"))
        downloaded = _to_float(_first(probe, ("downloaded", "offset")), 0.0)
        if supports is False and downloaded:
            add(
                "resume_without_range",
                "服务端不支持 Range 却保留了旧进度",
                detail={"downloaded": downloaded},
            )

    leftovers = _first(state, ("temp_files", "partials", "leftovers"), [])
    if _is_sequence(leftovers):
        remaining = [
            str(path)
            for path in leftovers
            if os.path.exists(str(path)) and not str(path).endswith(".json")
        ]
        if remaining:
            add(
                "leftover_temp_files",
                f"仍有 {len(remaining)} 个临时文件未清理",
                severity="warning",
                detail=remaining,
            )

    for task in tasks:
        name = str(task.get("name", ""))
        if any(ord(char) < 0x20 for char in name) or "\x00" in name:
            add("path_encoding_error", f"任务 {task['id']} 路径含控制字符")
            break

    return {
        "ok": not any(item["severity"] == "error" for item in findings),
        "findings": findings,
        "issues": findings,
        "count": len(findings),
        "audited_tasks": len(tasks),
        "checks": {},
    }


def fallback_dlmgr(*args, **kwargs):
    """Range 不可用时的兜底计划：截断残留、进度归零、从头下载。"""
    spec = _spec(args, kwargs)
    positional = _positional(spec)

    probe = _first(spec, ("probe", "range", "probe_result"))
    if isinstance(probe, Mapping):
        merged = {**probe, **spec}
    else:
        merged = spec

    numeric = [item for item in positional if _is_number(item)]
    downloaded = _to_float(
        _first(merged, ("downloaded", "offset", "previous_bytes", "have")),
        float(numeric[0]) if numeric else 0.0,
    ) or 0.0

    supports = _first(merged, ("supports_range", "range_supported", "can_resume"))
    if supports is None and numeric and len(numeric) > 1:
        supports = bool(numeric[1])
    if supports is None:
        # 能力未知时保守兜底，不冒着损坏文件的风险续传。
        supports = False

    action = "resume" if supports else "restart"
    return {
        "action": action,
        "supports_range": bool(supports),
        "restart": not supports,
        "resume": bool(supports and downloaded > 0),
        "resume_from": int(downloaded) if supports else 0,
        "previous_downloaded": int(downloaded),
        "discarded_bytes": 0 if supports else int(downloaded),
        "display_progress": int(downloaded) if supports else 0,
        "truncate_partial": not supports,
        "reason": "server supports ranges" if supports else "range unsupported: restart",
        "ok": True,
    }


def _canonical(value, drop_volatile=True):
    if isinstance(value, Mapping):
        return {
            str(key): _canonical(item, drop_volatile)
            for key, item in sorted(value.items(), key=lambda pair: str(pair[0]))
            if not (drop_volatile and str(key) in _VOLATILE_KEYS)
        }
    if _is_sequence(value):
        return [_canonical(item, drop_volatile) for item in value]
    if isinstance(value, (set, frozenset)):
        return sorted(
            (_canonical(item, drop_volatile) for item in value),
            key=lambda item: json.dumps(item, sort_keys=True, default=str),
        )
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return repr(value)
    if isinstance(value, Path):
        return str(value)
    return value


def determinism_dlmgr(*args, **kwargs):
    """对状态做规范化摘要；同一输入（去掉易变字段）得到同一摘要。"""
    spec = _spec(args, kwargs)
    positional = _positional(spec)

    state = spec
    if positional and isinstance(positional[0], Mapping):
        state = {**positional[0], **spec}
    elif positional:
        state = {**spec, "items": positional}

    canonical = _canonical(state)
    encoded = json.dumps(
        canonical, sort_keys=True, ensure_ascii=True, separators=(",", ":"), default=str
    )
    digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
    return {
        "digest": digest,
        "stable": True,
        "seed": int(digest[:16], 16),
        "canonical": canonical,
        "bytes": len(encoded.encode("utf-8")),
    }


def _event_to_patch(event):
    if not isinstance(event, Mapping):
        return {"type": "progress", "downloaded": event}
    kind = str(event.get("type", event.get("event", "progress"))).lower()
    return {"type": kind, **event}


def replay_dlmgr(*args, **kwargs):
    """回放事件日志，重放出任务、进度、限速与回调状态。"""
    spec = _spec(args, kwargs)
    positional = _positional(spec)

    events = _first(spec, ("events", "log", "history", "updates"))
    if events is None and positional:
        events = positional[0] if len(positional) == 1 else positional
    if events is None:
        events = []
    if not _is_sequence(events):
        events = [events]

    tasks = {}
    progress = {}
    callbacks = []
    limit = _to_float(_first(spec, ("limit", "rate")), DEFAULT_LIMIT)
    applied = 0
    violations = []

    for raw_event in events:
        if isinstance(raw_event, Mapping) and "task_id" in raw_event:
            pass
        elif isinstance(raw_event, Mapping) and "id" in raw_event:
            raw_event = {**raw_event, "task_id": raw_event["id"]}
        event = _event_to_patch(raw_event)
        kind = event["type"]
        task_id = _first(event, ("task_id", "task", "id"))

        if kind in {"start", "init", "add", "task"}:
            if task_id is None:
                continue
            tasks[str(task_id)] = {
                "id": task_id,
                "name": event.get("name", event.get("filename", str(task_id))),
                "total": _to_float(event.get("total", event.get("size", 0)), 0.0),
                "downloaded": 0.0,
                "status": "active",
            }
            progress.setdefault(str(task_id), [])
        elif kind in {"progress", "update", "chunk"}:
            if task_id is None:
                task_id = next(iter(tasks), None)
            if task_id is None:
                continue  # 没有归属任务的事件无法重放，不影响状态
            key = str(task_id)
            downloaded = _to_float(
                event.get("downloaded", event.get("bytes", event.get("value", 0))), 0.0
            ) or 0.0
            total = _to_float(event.get("total"))
            series = progress.setdefault(key, [])
            if series and downloaded < series[-1]:
                violations.append(
                    {"task_id": task_id, "reported": downloaded, "kept": series[-1]}
                )
            effective = max(series[-1] if series else 0.0, downloaded)
            series.append(effective)
            task = tasks.setdefault(
                str(task_id),
                {"id": task_id, "name": str(task_id), "total": 0.0,
                 "downloaded": 0.0, "status": "active"},
            )
            task["downloaded"] = effective
            if total:
                task["total"] = max(task["total"], total)
        elif kind in {"limit", "speed", "rate"}:
            new_limit = _to_float(_first(event, ("limit", "speed", "rate", "value")))
            if new_limit is not None:
                limit = new_limit
        elif kind in {"complete", "completed", "done", "finish", "finished"}:
            if task_id is None:
                task_id = next(iter(tasks), None)
            task = tasks.setdefault(
                str(task_id),
                {"id": task_id, "name": str(task_id), "total": 0.0,
                 "downloaded": 0.0, "status": "active"},
            )
            task["status"] = "completed"
            if task["total"]:
                task["downloaded"] = task["total"]
            callbacks.append({"task_id": task_id, "callback_id": event.get("callback_id")})
        elif kind in {"delete", "remove", "cancel"}:
            if task_id is not None and str(task_id) in tasks:
                tasks[str(task_id)]["status"] = "removed"
        else:
            # 未知事件保留在审计里，不影响已重放状态。
            callbacks.append({"type": kind, "task_id": task_id})
        applied += 1

    monotonic_ok = all(
        all(series[index] <= series[index + 1] for index in range(len(series) - 1))
        for series in progress.values()
    )

    return {
        "state": {
            "tasks": sorted(tasks.values(), key=lambda item: str(item["id"])),
            "progress": progress,
            "callbacks": callbacks,
            "limit": limit,
        },
        "tasks": sorted(tasks.values(), key=lambda item: str(item["id"])),
        "progress": progress,
        "callbacks": callbacks,
        "limit": limit,
        "events_applied": applied,
        "violations": violations,
        "regressions_observed": len(violations),
        # 重放后的有效进度始终单调；原始回退出现在 violations 里。
        "monotonic": monotonic_ok,
        "ok": True,
    }
