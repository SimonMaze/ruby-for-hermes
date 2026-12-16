"""ClickUp collector: tasks assigned to the authenticated user, overdue or due within ``horizon_h``.

Reads through the Hermes connector gateway (the ``clickup_mcp`` app connection), so it needs no
token of its own — the same account the desktop app uses. Assignee ``"me"`` is resolved to a
numeric user id once per process. Space is not in the connector payload, so the lane comes from the list name; anything
unmapped falls to ``unmapped_lane``. Tasks without a due date are skipped (not time-relevant),
matching reminders.
"""
from __future__ import annotations

import hashlib
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from ..schedule import to_local, to_utc
from . import base

SOURCE = "clickup"
_AGENT = Path.home() / ".hermes" / "hermes-agent"
_me_id: str | None = None


def _gateway():
    if str(_AGENT) not in sys.path:
        sys.path.insert(0, str(_AGENT))
    from tools.connectors.gateway.client import ConnectorClient
    from tools.connectors.gateway.merge import PlannedCall
    return ConnectorClient(), PlannedCall


def _call(tool: str, arguments: dict) -> dict:
    client, PlannedCall = _gateway()
    plan = PlannedCall(position=0, name=tool, connector="clickup_mcp", tool=tool, arguments=arguments)
    res = client.execute([plan])
    if not res or res[0].get("error"):
        err = (res[0].get("error") if res else None) or {}
        raise base.CollectorError(str(err.get("code") or "gateway_error")[:40])
    data = res[0].get("data") or {}
    if isinstance(data, dict) and data.get("successful") is False:
        raise base.CollectorError("clickup_error")
    return data.get("data") if isinstance(data, dict) else data


def _assignee() -> str:
    global _me_id
    if _me_id is None:
        resolved = _call("CLICKUP_MCP_CLICKUP_RESOLVE_ASSIGNEES", {"assignees": ["me"]})
        ids = resolved.get("userIds") if isinstance(resolved, dict) else None
        if not ids:
            raise base.CollectorError("no_assignee")
        _me_id = str(ids[0])
    return _me_id


def _due(raw) -> datetime | None:
    """ClickUp returns due dates as epoch milliseconds."""
    if raw is None:
        return None
    try:
        ms = float(raw)
    except (TypeError, ValueError):
        return None
    return datetime.fromtimestamp(ms / 1000, timezone.utc)


def collect(cfg: dict, now: datetime, **_) -> base.Result:
    def body() -> base.Result:
        now_utc = to_utc(now)
        horizon = now_utc + timedelta(hours=float(cfg.get("horizon_h", 48)))
        overdue_floor = now_utc - timedelta(days=float(cfg.get("overdue_days", 14)))
        doc = _call("CLICKUP_MCP_CLICKUP_FILTER_TASKS", {
            "assignees": [_assignee()],
            "due_date_from": to_local(overdue_floor).date().isoformat(),
            "due_date_to": to_local(horizon).date().isoformat(),
            "order_by": "due_date",
        })
        tasks = doc.get("tasks") if isinstance(doc, dict) else None
        if not isinstance(tasks, list):
            return base.failed(SOURCE, "bad_result")
        fetched = base.stamp(now)
        default = cfg.get("unmapped_lane", base.STRICT_LANE)
        records = []
        for t in tasks:
            if not isinstance(t, dict):
                continue
            due = _due(t.get("due_date"))
            if due is None or not (overdue_floor <= due <= horizon):
                continue
            status = t.get("status")
            status_name = status.get("status") if isinstance(status, dict) else str(status or "")
            if status_name.lower() in ("closed", "done", "complete"):
                continue
            list_name = ((t.get("list") or {}).get("name") if isinstance(t.get("list"), dict) else None) or ""
            lane = base.resolve_lane([list_name], cfg.get("lists", {}), default)
            if lane == base.IGNORE:
                continue
            task_id = str(t.get("id") or "")
            ref = "clickup:" + hashlib.sha256(task_id.encode()).hexdigest()[:16]
            fields = {"title": base.clip(t.get("name")),
                      "due": to_local(due).isoformat(timespec="seconds"),
                      "overdue": due < now_utc, "status": base.clip(status_name, 40)}
            if lane != "work":
                fields["list"] = base.clip(list_name, 80)
            records.append(base.record(lane, SOURCE, ref, fetched, **fields))
        records.sort(key=lambda r: (r["due"], r["ref"]))
        records = records[: int(cfg.get("limit", 50))]
        truncated = bool(doc.get("has_more"))
        return base.Result(records, base.coverage(SOURCE, not truncated, "truncated" if truncated else None,
                                                   len(records)))

    return base.guarded(SOURCE, body)
