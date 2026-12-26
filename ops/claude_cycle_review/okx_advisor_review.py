#!/usr/bin/env python3
"""Host-side advisor review driver for OKX v3 cycles (advisors write, lead audits).

Several `agy` advisor panes review complete OKX v3 cycles (own quota, no Claude)
and stage validated JSON answers under ``<root>/staged/<agent>.jsonl`` while
holding a long claim lease (default 720 minutes). The lead Claude audits every
staged answer via ``table`` and explicitly approves IDs for ``apply`` (or
re-queues with ``reject-staged``).

Safety guarantees:
- Complete cycles only: drops any task whose cycle status is not ``complete``
  (and immediately releases its claim).
- ``run`` NEVER calls ``--apply-responses`` for staged verdicts; verdicts are
  only applied when the lead explicitly runs ``apply --ids`` or
  ``apply --all-approved``.
- Never auto-answers permission dialogs: the only pane key sent is a single
  ``alt+m`` submit key after ``herdr agent prompt``. If the advisor stays
  ``blocked`` for > 2 minutes, the driver logs cleanly, releases un-staged
  claims, and stops (exit code 2).
- Waits until all expected output files exist with ``mtime > prompt_sent_at``
  AND the advisor agent is idle (``agent_status != 'working'``) for 30s before
  reading.
- Releases claims on SIGTERM/SIGINT, blocked advisor, dropped/non-shard tasks,
  and missing/invalid advisor JSON via tempfail release.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import signal
import subprocess
import sys
import time
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DEFAULT_API_CONTAINER = "sentinelperp-api-1"
DEFAULT_LEASE_MINUTES = 720
DEFAULT_SHARD = 0
DEFAULT_NSHARD = 1
DEFAULT_BATCH = 3
DEFAULT_MAX_BATCHES = 10
DEFAULT_SUBMIT_DELAY_SECONDS = 4.0
DEFAULT_IDLE_REQUIRED_SECONDS = 30.0
DEFAULT_BLOCKED_LIMIT_SECONDS = 120.0
DEFAULT_WAIT_TIMEOUT_SECONDS = 1500.0
DEFAULT_POLL_SECONDS = 10.0
DEFAULT_PROMPT_VERSION = "okx-cycle-review-v1"

VALID_VERDICTS = frozenset({"keep", "adjust", "reject", "merge_next"})
VALID_ERRORS = frozenset(
    {"start", "top", "end", "bounce", "rebound", "too_small", "other", "none"}
)
REQUIRED_ANSWER_KEYS = ("verdict", "error", "start", "top", "end", "reason")

VERDICT_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": list(REQUIRED_ANSWER_KEYS),
    "properties": {
        "verdict": {
            "type": "string",
            "enum": ["keep", "adjust", "reject", "merge_next"],
        },
        "error": {
            "type": "string",
            "enum": [
                "start",
                "top",
                "end",
                "bounce",
                "rebound",
                "too_small",
                "other",
                "none",
            ],
        },
        "start": {"type": "string"},
        "top": {"type": "string"},
        "end": {"type": "string"},
        "reason": {"type": "string"},
    },
}

_PIVOT_ID_RE = re.compile(r"^[pP]\d+$")
_CODE_FENCE_RE = re.compile(r"^```(?:json)?\s*|\s*```$", re.IGNORECASE)
_STATUS_KV_RE = re.compile(
    r'"?agent_status"?\s*[:=]\s*"?([a-zA-Z_-]+)"?', re.IGNORECASE
)
_PROG_START_RE = re.compile(r"-\s*起涨：(\d\d-\d\d \d\d:\d\d\s+\S+)")
_PROG_TOP_RE = re.compile(
    r"-\s*顶点：(\d\d-\d\d \d\d:\d\d\s+\S+).*?涨\s*([0-9.]+)%",
    re.S,
)
_PROG_END_RE = re.compile(
    r"-\s*结束：(\d\d-\d\d \d\d:\d\d\s+\S+).*?跌\s*([0-9.]+)%",
    re.S,
)
_PIVOT_LINE_RE = re.compile(
    r"^(P\d+)\s+([LH])\s+(\d\d-\d\d \d\d:\d\d)\s+([0-9.eE+-]+)", re.M
)


class AdvisorBlockedError(RuntimeError):
    """Raised when the advisor pane remains blocked past the allowed limit."""


class ShutdownRequestedError(RuntimeError):
    """Raised on SIGTERM/SIGINT so un-staged claims are released cleanly."""


# ---------------------------------------------------------------------------
# Pure helpers (sharding, complete-only filter, validation, staging, table)
# ---------------------------------------------------------------------------


def default_advisor_model(agent: str) -> str:
    """Return canonical advisor model tag ``gemini (<agent> agy)``."""
    name = (agent or "advisor").strip() or "advisor"
    return f"gemini ({name} agy)"


def make_run_tag(
    now: float | None = None,
    pid: int | None = None,
    agent: str | None = None,
) -> str:
    """Return a collision-free batch tag for parallel/restarted advisor runs."""
    ts = time.strftime("r%m%d%H%M%S", time.gmtime(now))
    proc_id = os.getpid() if pid is None else int(pid)
    if agent:
        slug = re.sub(r"[^a-zA-Z0-9_-]+", "-", agent.strip()).strip("-")
        if slug:
            return f"{ts}-{slug}-{proc_id}"
    return f"{ts}-{proc_id}"


def validate_shard_args(shard: int, nshard: int) -> tuple[int, int]:
    total = int(nshard)
    index = int(shard)
    if total < 1:
        raise ValueError(f"nshard must be >= 1, got {total}")
    if not (0 <= index < total):
        raise ValueError(f"shard must be in [0, {total - 1}], got {index}")
    return index, total


def is_complete_task(task: Mapping[str, Any]) -> bool:
    """Return False if a task explicitly belongs to a non-complete/open cycle."""
    for key in ("status", "cycle_status"):
        if key in task and task[key] is not None:
            if str(task[key]).strip().lower() != "complete":
                return False
    if "end_at" in task and task["end_at"] is None:
        return False
    return True


def filter_complete_tasks(
    tasks: Sequence[Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], list[int]]:
    """Keep only complete-cycle tasks; return ``(kept, dropped_cycle_ids)``."""
    kept: list[dict[str, Any]] = []
    dropped: list[int] = []
    for task in tasks:
        if is_complete_task(task):
            kept.append(dict(task))
        elif task.get("cycle_id") is not None:
            dropped.append(int(task["cycle_id"]))
    return kept, dropped


def filter_shard_ids(
    ids: Sequence[int],
    shard: int = DEFAULT_SHARD,
    nshard: int = DEFAULT_NSHARD,
) -> list[int]:
    """Filter integer cycle IDs to one shard (``cycle_id % nshard == shard``)."""
    index, total = validate_shard_args(shard, nshard)
    if total == 1:
        return [int(x) for x in ids]
    return [int(x) for x in ids if int(x) % total == index]


def filter_shard_tasks(
    tasks: Sequence[Mapping[str, Any]],
    *,
    shard: int = DEFAULT_SHARD,
    nshard: int = DEFAULT_NSHARD,
    limit: int | None = None,
) -> tuple[list[dict[str, Any]], list[int]]:
    """Select up to limit tasks for one shard; return (selected, dropped_ids)."""
    index, total = validate_shard_args(shard, nshard)
    selected: list[dict[str, Any]] = []
    dropped: list[int] = []
    for task in tasks:
        cid = int(task["cycle_id"])
        matches = (total == 1) or (cid % total == index)
        if matches and (limit is None or len(selected) < limit):
            selected.append(dict(task))
        else:
            dropped.append(cid)
    return selected, dropped


def validate_answer_shape(obj: Any) -> tuple[bool, str]:
    """Validate that an advisor answer matches ``okx_review``'s verdict JSON schema."""
    if not isinstance(obj, Mapping):
        return False, "non_object_json"
    keys = set(obj.keys())
    required = set(REQUIRED_ANSWER_KEYS)
    missing = sorted(required - keys)
    if missing:
        return False, f"missing_keys:{','.join(missing)}"
    extra = sorted(keys - required)
    if extra:
        return False, f"extra_keys:{','.join(extra)}"
    for key in REQUIRED_ANSWER_KEYS:
        if not isinstance(obj[key], str):
            return False, f"non_string:{key}"
    verdict = obj["verdict"].strip()
    if verdict not in VALID_VERDICTS:
        return False, f"invalid_verdict:{verdict}"
    error = obj["error"].strip()
    if error not in VALID_ERRORS:
        return False, f"invalid_error:{error}"
    if not obj["reason"].strip():
        return False, "empty_reason"
    if verdict == "adjust":
        for fld in ("start", "top", "end"):
            if not _PIVOT_ID_RE.match(obj[fld].strip()):
                return False, f"bad_pivot_id:{fld}"
    return True, ""


def parse_prompt_summary(user_prompt: str) -> dict[str, Any]:
    """Extract program bounds, rise%/fall%, and P# lookup from ``user_prompt``."""
    text = user_prompt or ""
    m_s = _PROG_START_RE.search(text)
    m_t = _PROG_TOP_RE.search(text)
    m_e = _PROG_END_RE.search(text)
    pivots: dict[str, str] = {}
    for m in _PIVOT_LINE_RE.finditer(text):
        pivots[m.group(1).upper()] = f"{m.group(3)} {m.group(4)}"
    return {
        "start": m_s.group(1) if m_s else "-",
        "top": m_t.group(1) if m_t else "-",
        "end": m_e.group(1) if m_e else "-",
        "rise_pct": f"{m_t.group(2)}%" if m_t else "-",
        "fall_pct": f"{m_e.group(2)}%" if m_e else "-",
        "pivots": pivots,
    }


def apply_lead_note(user_prompt: str, note: str | None) -> str:
    """Append an optional lead rejection note to ``user_prompt``."""
    cleaned = (note or "").strip()
    if not cleaned:
        return user_prompt
    return f"{user_prompt}\n\n【主审 Claude 退回说明】\n{cleaned}"


def build_submit_cmd(pane: str) -> list[str]:
    """Return the herdr command to submit a queued prompt in an agy pane."""
    target = pane.strip()
    if not target:
        raise ValueError("pane must be non-empty")
    return ["herdr", "pane", "send-keys", target, "alt+m"]


def build_advisor_prompt(input_paths: Sequence[str], out_dir: str) -> str:
    """Build explicit file-scoped advisor prompt (no folder listing or shell)."""
    in_list = " ".join(input_paths)
    return (
        "OKX v3 cycle review task. "
        "Read ONLY these files (do NOT list any folder, do NOT run any shell "
        f"command): {in_list} . "
        "Each file contains system_prompt (your rules — follow them strictly), "
        "user_prompt (the cycle bounds, pivots P1..Pn, and 4h bars), and "
        "json_schema. For each input file, write ONE valid JSON object matching "
        f"its json_schema to {out_dir}/<cycle_id>.json "
        "(pure JSON only, no markdown fences, exact keys: "
        "verdict, error, start, top, end, reason). "
        "Write reason in simplified Chinese (1-2 concise sentences). "
        "Do not run shell commands or touch any other path. "
        "Main session only, no subagents. Stop when all files are written."
    )


def parse_advisor_status(raw_output: str) -> str:
    """Parse ``agent_status`` from ``herdr agent get <agent>`` output."""
    text = (raw_output or "").strip()
    if not text:
        return "unknown"
    try:
        doc = json.loads(text)
        if isinstance(doc, dict):
            val = doc.get("agent_status") or doc.get("status")
            if isinstance(val, str) and val.strip():
                return val.strip().lower()
    except json.JSONDecodeError:
        pass
    match = _STATUS_KV_RE.search(text)
    if match:
        return match.group(1).strip().lower()
    return "unknown"


def evaluate_wait_state(
    *,
    expected_ids: set[int],
    fresh_ids: set[int],
    agent_status: str,
    idle_seconds: float,
    blocked_seconds: float,
    idle_required: float = DEFAULT_IDLE_REQUIRED_SECONDS,
    blocked_limit: float = DEFAULT_BLOCKED_LIMIT_SECONDS,
) -> str:
    """Pure wait-loop transition: ``'blocked_abort' | 'done' | 'wait'``."""
    status = (agent_status or "unknown").strip().lower()
    if status == "blocked" and blocked_seconds > blocked_limit:
        return "blocked_abort"
    if expected_ids <= fresh_ids and status != "working":
        if idle_seconds >= idle_required:
            return "done"
    return "wait"


def list_fresh_json_ids(
    out_dir: str | Path,
    expected_ids: set[int],
    prompt_mtime: float,
) -> set[int]:
    """Return expected cycle IDs whose output file exists with mtime > prompt_mtime."""
    root = Path(out_dir)
    if not root.is_dir():
        return set()
    fresh: set[int] = set()
    for cid in expected_ids:
        path = root / f"{cid}.json"
        try:
            st = path.stat()
        except OSError:
            continue
        if st.st_size > 0 and st.st_mtime > prompt_mtime:
            fresh.add(cid)
    return fresh


def collect_fresh_outputs(
    out_dir: str | Path,
    expected_ids: Sequence[int],
    prompt_mtime: float,
) -> tuple[dict[int, dict[str, Any]], list[int], dict[int, str]]:
    """Read and schema-validate advisor JSON outputs newer than ``prompt_mtime``."""
    root = Path(out_dir)
    valid: dict[int, dict[str, Any]] = {}
    bad: list[int] = []
    reasons: dict[int, str] = {}
    for cid in [int(x) for x in expected_ids]:
        path = root / f"{cid}.json"
        if not path.is_file():
            bad.append(cid)
            reasons[cid] = "missing"
            continue
        try:
            st = path.stat()
        except OSError as exc:
            bad.append(cid)
            reasons[cid] = f"stat_error({type(exc).__name__})"
            continue
        if st.st_mtime <= prompt_mtime:
            bad.append(cid)
            reasons[cid] = "stale_mtime"
            continue
        try:
            txt = path.read_text(encoding="utf-8").strip()
            txt = _CODE_FENCE_RE.sub("", txt).strip()
            parsed = json.loads(txt)
        except Exception as exc:
            bad.append(cid)
            reasons[cid] = f"invalid_json({type(exc).__name__})"
            continue
        ok, err = validate_answer_shape(parsed)
        if not ok:
            bad.append(cid)
            reasons[cid] = err
            continue
        valid[cid] = dict(parsed)
    return valid, bad, reasons


def make_staged_record(
    task: Mapping[str, Any],
    answer: Mapping[str, Any],
    *,
    agent: str,
    tag: str,
    staged_at: str | None = None,
) -> dict[str, Any]:
    """Build one JSONL record for ``<root>/staged/<agent>.jsonl``."""
    cid = int(task["cycle_id"])
    stamp = staged_at or datetime.now(timezone.utc).isoformat()
    return {
        "cycle_id": cid,
        "symbol": str(task.get("symbol") or ""),
        "task_id": f"{tag}:{cid}",
        "attempt": int(task.get("attempt") or 1),
        "stage": str(task.get("stage") or "initial"),
        "prompt_version": str(task.get("prompt_version") or DEFAULT_PROMPT_VERSION),
        "answer": dict(answer),
        "model": default_advisor_model(agent),
        "staged_at": stamp,
        "program": parse_prompt_summary(str(task.get("user_prompt") or "")),
    }


def append_staged_records(
    root: str | Path,
    agent: str,
    records: Sequence[Mapping[str, Any]],
) -> Path:
    """Append staged JSONL records to ``<root>/staged/<agent>.jsonl``."""
    staged_dir = Path(root) / "staged"
    staged_dir.mkdir(parents=True, exist_ok=True)
    slug = re.sub(r"[^a-zA-Z0-9_-]+", "-", agent.strip()).strip("-") or "advisor"
    path = staged_dir / f"{slug}.jsonl"
    with path.open("a", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(dict(rec), ensure_ascii=False) + "\n")
    return path


def _load_id_ledger(path: Path) -> tuple[dict[int, str], set[str]]:
    """Read latest ts per cycle_id and resolved task_ids from a JSONL ledger."""
    by_id: dict[int, str] = {}
    task_ids: set[str] = set()
    if not path.is_file():
        return by_id, task_ids
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            doc = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(doc, Mapping):
            if doc.get("cycle_id") is not None:
                by_id[int(doc["cycle_id"])] = str(doc.get("ts") or "")
            if doc.get("task_id"):
                task_ids.add(str(doc["task_id"]))
    return by_id, task_ids


def _append_id_ledger(
    path: Path,
    cycle_ids: Sequence[int],
    *,
    action: str,
    note: str = "",
    task_ids_by_cycle: Mapping[int, str] | None = None,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc).isoformat()
    with path.open("a", encoding="utf-8") as fh:
        for cid in cycle_ids:
            ic = int(cid)
            rec: dict[str, Any] = {"cycle_id": ic, "action": action, "ts": ts}
            if task_ids_by_cycle and ic in task_ids_by_cycle:
                rec["task_id"] = task_ids_by_cycle[ic]
            if note:
                rec["note"] = note
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")


def load_staged_records(
    root: str | Path,
    *,
    agent: str | None = None,
    include_resolved: bool = False,
) -> list[dict[str, Any]]:
    """Load latest staged record per cycle_id under ``<root>/staged/*.jsonl``."""
    root_path = Path(root)
    staged_dir = root_path / "staged"
    if not staged_dir.is_dir():
        return []
    files = sorted(staged_dir.glob("*.jsonl"))
    if agent:
        slug = re.sub(r"[^a-zA-Z0-9_-]+", "-", agent.strip()).strip("-")
        files = [f for f in files if f.stem == slug]

    latest_by_id: dict[int, dict[str, Any]] = {}
    for path in files:
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(rec, dict) or rec.get("cycle_id") is None:
                continue
            cid = int(rec["cycle_id"])
            prev = latest_by_id.get(cid)
            if prev is None or str(rec.get("staged_at") or "") >= str(
                prev.get("staged_at") or ""
            ):
                latest_by_id[cid] = rec

    if not include_resolved:
        applied, applied_tasks = _load_id_ledger(root_path / "applied.jsonl")
        rejected, rejected_tasks = _load_id_ledger(root_path / "rejected.jsonl")
        resolved_tasks = applied_tasks | rejected_tasks
        filtered: dict[int, dict[str, Any]] = {}
        for cid, rec in latest_by_id.items():
            tid = str(rec.get("task_id") or "")
            if tid and tid in resolved_tasks:
                continue
            st_ts = str(rec.get("staged_at") or "")
            app_ts = applied.get(cid, "")
            rej_ts = rejected.get(cid, "")
            if (app_ts and app_ts >= st_ts) or (rej_ts and rej_ts >= st_ts):
                continue
            filtered[cid] = rec
        latest_by_id = filtered

    return [latest_by_id[cid] for cid in sorted(latest_by_id)]


def parse_id_list(raw: str | None) -> list[int]:
    """Parse comma/whitespace-separated integer cycle IDs preserving order."""
    if not raw:
        return []
    seen: set[int] = set()
    out: list[int] = []
    for tok in re.split(r"[\s,]+", raw.strip()):
        if not tok:
            continue
        cid = int(tok)
        if cid not in seen:
            seen.add(cid)
            out.append(cid)
    return out


def parse_approved_ids_file(path: str | Path) -> list[int]:
    """Parse approved cycle IDs from a file (JSON array or line/comma-separated)."""
    text = Path(path).read_text(encoding="utf-8").strip()
    if not text:
        return []
    if text.startswith("["):
        data = json.loads(text)
        if not isinstance(data, list):
            raise ValueError("approved IDs JSON must be a list of integers")
        seen: set[int] = set()
        out: list[int] = []
        for item in data:
            cid = int(item)
            if cid not in seen:
                seen.add(cid)
                out.append(cid)
        return out
    lines: list[str] = []
    for line in text.splitlines():
        clean = line.split("#", 1)[0].strip()
        if clean:
            lines.append(clean)
    return parse_id_list(" ".join(lines))


def select_approved_apply_payload(
    staged_records: Sequence[Mapping[str, Any]],
    approved_ids: Sequence[int],
) -> tuple[list[dict[str, Any]], list[int]]:
    """Build ``okx_review --apply-responses`` payload ONLY for ``approved_ids``."""
    by_id = {int(r["cycle_id"]): r for r in staged_records}
    payload: list[dict[str, Any]] = []
    missing: list[int] = []
    for cid in [int(x) for x in approved_ids]:
        rec = by_id.get(cid)
        if rec is None:
            missing.append(cid)
            continue
        answer = rec.get("answer")
        ok, _ = validate_answer_shape(answer)
        if not ok:
            missing.append(cid)
            continue
        payload.append(
            {
                "cycle_id": cid,
                "model": str(rec.get("model") or default_advisor_model("advisor")),
                "prompt_version": str(
                    rec.get("prompt_version") or DEFAULT_PROMPT_VERSION
                ),
                "reviewed_at": rec.get("staged_at"),
                "response": dict(answer),
            }
        )
    return payload, missing


def _format_new_bounds(rec: Mapping[str, Any]) -> str:
    ans = rec.get("answer") or {}
    verdict = str(ans.get("verdict") or "")
    if verdict != "adjust":
        return "-"
    pivots = (rec.get("program") or {}).get("pivots") or {}
    parts: list[str] = []
    for fld in ("start", "top", "end"):
        pid = str(ans.get(fld) or "").strip().upper()
        if pid in pivots:
            parts.append(f"{pid}({pivots[pid]})")
        else:
            parts.append(pid or "?")
    return " / ".join(parts)


def format_audit_table(records: Sequence[Mapping[str, Any]]) -> str:
    """Format staged advisor answers as a compact audit table for lead review."""
    if not records:
        return "(no pending staged advisor reviews)"
    headers = (
        "id",
        "symbol",
        "prog_start",
        "prog_top",
        "prog_end",
        "rise%",
        "fall%",
        "verdict",
        "new_bounds",
        "reason",
    )
    rows: list[tuple[str, ...]] = []
    for rec in records:
        prog = rec.get("program") or {}
        ans = rec.get("answer") or {}
        sym = str(rec.get("symbol") or "").removesuffix("-USDT-SWAP")
        reason = re.sub(r"\s+", " ", str(ans.get("reason") or "").strip())
        if len(reason) > 60:
            reason = reason[:57] + "..."
        rows.append(
            (
                str(rec["cycle_id"]),
                sym,
                str(prog.get("start") or "-"),
                str(prog.get("top") or "-"),
                str(prog.get("end") or "-"),
                str(prog.get("rise_pct") or "-"),
                str(prog.get("fall_pct") or "-"),
                str(ans.get("verdict") or "-"),
                _format_new_bounds(rec),
                reason,
            )
        )
    widths = [
        max(len(headers[i]), *(len(r[i]) for r in rows)) for i in range(len(headers))
    ]
    sep = " | "
    out = [
        sep.join(headers[i].ljust(widths[i]) for i in range(len(headers))),
        "-+-".join("-" * widths[i] for i in range(len(headers))),
    ]
    for r in rows:
        out.append(sep.join(r[i].ljust(widths[i]) for i in range(len(headers))))
    out.append(f"total={len(rows)}")
    return "\n".join(out)


# ---------------------------------------------------------------------------
# Host I/O helpers (docker exec & herdr subprocess wrappers)
# ---------------------------------------------------------------------------


def _log(*parts: Any) -> None:
    stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    print(stamp, "[okx_advisor_review]", *parts, file=sys.stderr, flush=True)


def _sh(
    cmd: Sequence[str], inp: str | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(list(cmd), input=inp, capture_output=True, text=True)


def _review_cmd(container: str) -> list[str]:
    return [
        "docker",
        "exec",
        "-i",
        container,
        "python",
        "-m",
        "backend.library.okx_review",
    ]


def release_claims_via_container(
    cycle_ids: Sequence[int],
    *,
    container: str = DEFAULT_API_CONTAINER,
    runner=_sh,
) -> bool:
    """Release review claims immediately via okx_review tempfail release."""
    ids = sorted({int(x) for x in cycle_ids})
    if not ids:
        return True
    payload = [
        {
            "cycle_id": cid,
            "tempfail": True,
            "error": "timeout: released by advisor driver",
        }
        for cid in ids
    ]
    cmd = [*_review_cmd(container), "--apply-responses", "-"]
    res = runner(cmd, json.dumps(payload, ensure_ascii=False))
    if res.returncode != 0:
        _log(f"release claims failed ids={ids} rc={res.returncode}: {res.stderr[:200]}")
        return False
    _log(f"released claims ids={ids}")
    return True


def _consume_lead_note(notes_dir: Path, cycle_id: int) -> str:
    note_file = notes_dir / f"{cycle_id}.txt"
    if not note_file.is_file():
        return ""
    text = note_file.read_text(encoding="utf-8").strip()
    try:
        note_file.unlink()
    except OSError:
        pass
    return text


def _write_lead_note(notes_dir: Path, cycle_id: int, note: str) -> Path:
    notes_dir.mkdir(parents=True, exist_ok=True)
    path = notes_dir / f"{cycle_id}.txt"
    path.write_text(note.strip(), encoding="utf-8")
    return path


def _export_sharded_tasks(
    *,
    shard: int,
    nshard: int,
    batch: int,
    lease_minutes: int,
    container: str,
    notes_dir: Path | None = None,
    cycle_ids: Sequence[int] | None = None,
    runner=_sh,
) -> list[dict[str, Any]]:
    """Export complete-only tasks for one shard and release unselected claims."""
    index, total = validate_shard_args(shard, nshard)
    batch_n = max(1, int(batch))
    target_ids = (
        filter_shard_ids(cycle_ids, shard=index, nshard=total)
        if cycle_ids is not None
        else None
    )
    if target_ids is not None and not target_ids:
        return []

    fetch_n = (
        min(len(target_ids), batch_n)
        if target_ids is not None
        else min(batch_n * total, 100)
    )
    cmd = [
        *_review_cmd(container),
        "--export",
        str(fetch_n),
        "--lease-minutes",
        str(int(lease_minutes)),
    ]
    if target_ids is not None:
        cmd.extend(["--cycle-ids", ",".join(str(x) for x in target_ids)])

    res = runner(cmd, None)
    if res.returncode != 0:
        err = res.stderr.strip()[:300]
        raise RuntimeError(f"okx_review --export failed rc={res.returncode}: {err}")
    raw_text = (res.stdout or "").strip()
    if not raw_text:
        return []
    raw_tasks = json.loads(raw_text)
    if not isinstance(raw_tasks, list):
        raise RuntimeError("okx_review --export returned non-list JSON")

    complete_tasks, non_complete_ids = filter_complete_tasks(raw_tasks)
    if non_complete_ids:
        _log(f"dropped non-complete cycle(s) ids={non_complete_ids}")
    selected, other_shard_ids = filter_shard_tasks(
        complete_tasks, shard=index, nshard=total, limit=batch_n
    )
    to_release = sorted(set(non_complete_ids) | set(other_shard_ids))
    if to_release:
        release_claims_via_container(to_release, container=container, runner=runner)

    out: list[dict[str, Any]] = []
    for task in selected:
        item = dict(task)
        if notes_dir is not None:
            note = _consume_lead_note(notes_dir, int(item["cycle_id"]))
            if note:
                item["user_prompt"] = apply_lead_note(
                    str(item.get("user_prompt") or ""), note
                )
        item["json_schema"] = VERDICT_JSON_SCHEMA
        out.append(item)
    return out


# ---------------------------------------------------------------------------
# CLI Modes: export, run, table, apply, reject-staged, release
# ---------------------------------------------------------------------------


def cmd_export(args: argparse.Namespace) -> int:
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    notes_dir = Path(args.notes_dir) if args.notes_dir else out_dir / "notes"
    cids = parse_id_list(args.cycle_ids) if args.cycle_ids else None
    tasks = _export_sharded_tasks(
        shard=args.shard,
        nshard=args.nshard,
        batch=args.batch,
        lease_minutes=args.lease_minutes,
        container=args.container,
        notes_dir=notes_dir,
        cycle_ids=cids,
    )
    paths: list[str] = []
    for task in tasks:
        cid = int(task["cycle_id"])
        p = out_dir / f"{cid}.json"
        p.write_text(json.dumps(task, ensure_ascii=False, indent=1), encoding="utf-8")
        paths.append(str(p))
    manifest = {
        "shard": args.shard,
        "nshard": args.nshard,
        "lease_minutes": args.lease_minutes,
        "count": len(tasks),
        "cycle_ids": [int(t["cycle_id"]) for t in tasks],
        "files": paths,
    }
    (out_dir / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(manifest, ensure_ascii=False))
    return 0


class AdvisorRunDriver:
    """Loop: export -> prompt advisor pane -> wait -> validate -> stage JSONL."""

    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.root = Path(args.root)
        self.stop_requested = False
        self.active_claimed: set[int] = set()

    def request_stop(self, signum: int, _frame: Any) -> None:
        _log(f"received signal {signum}; releasing un-staged claims and stopping")
        self.stop_requested = True

    def _release(self, cycle_ids: Sequence[int]) -> None:
        ids = sorted({int(x) for x in cycle_ids})
        if not ids:
            return
        release_claims_via_container(ids, container=self.args.container)
        self.active_claimed.difference_update(ids)

    def _run_one_batch(self, tasks: Sequence[dict[str, Any]], tag: str) -> int:
        in_dir = self.root / "in" / tag
        out_dir = self.root / "out"
        in_dir.mkdir(parents=True, exist_ok=True)
        out_dir.mkdir(parents=True, exist_ok=True)

        input_paths: list[str] = []
        expected_ids: list[int] = []
        for task in tasks:
            cid = int(task["cycle_id"])
            expected_ids.append(cid)
            self.active_claimed.add(cid)
            p = in_dir / f"{cid}.json"
            p.write_text(
                json.dumps(task, ensure_ascii=False, indent=1), encoding="utf-8"
            )
            input_paths.append(str(p))

        prompt_sent_at = time.time()
        msg = build_advisor_prompt(input_paths, str(out_dir))
        prompted = False
        for attempt in range(1, 4):
            res = _sh(["herdr", "agent", "prompt", self.args.agent, msg])
            if res.returncode == 0:
                prompted = True
                break
            _log(f"herdr prompt attempt={attempt} failed: {res.stderr.strip()[:200]}")
            time.sleep(3)
        if not prompted:
            _log(f"failed to prompt {self.args.agent}; releasing ids={expected_ids}")
            self._release(expected_ids)
            return 0

        if self.args.submit_delay > 0:
            time.sleep(self.args.submit_delay)
        sub = _sh(build_submit_cmd(self.args.pane))
        if sub.returncode != 0:
            err = sub.stderr.strip()[:200]
            _log(f"herdr alt+m failed pane={self.args.pane}: {err}")

        expected_set = set(expected_ids)
        deadline = time.time() + self.args.wait_timeout
        idle_since: float | None = None
        blocked_since: float | None = None

        while time.time() < deadline:
            if self.stop_requested:
                raise ShutdownRequestedError("stop requested")
            time.sleep(self.args.poll_seconds)
            now_ts = time.time()
            st_res = _sh(["herdr", "agent", "get", self.args.agent])
            agent_status = parse_advisor_status(st_res.stdout)
            fresh_ids = list_fresh_json_ids(out_dir, expected_set, prompt_sent_at)

            if agent_status == "blocked":
                if blocked_since is None:
                    blocked_since = now_ts
                    _log(
                        f"advisor {self.args.agent} blocked (tag={tag}); "
                        f"waiting up to {self.args.blocked_limit:.0f}s (no auto-answer)"
                    )
            else:
                blocked_since = None

            if expected_set <= fresh_ids and agent_status != "working":
                if idle_since is None:
                    idle_since = now_ts
            else:
                idle_since = None

            state = evaluate_wait_state(
                expected_ids=expected_set,
                fresh_ids=fresh_ids,
                agent_status=agent_status,
                idle_seconds=(now_ts - idle_since) if idle_since is not None else 0.0,
                blocked_seconds=(
                    (now_ts - blocked_since) if blocked_since is not None else 0.0
                ),
                idle_required=self.args.idle_required,
                blocked_limit=self.args.blocked_limit,
            )
            if state == "blocked_abort":
                limit_s = f"{self.args.blocked_limit:.0f}s"
                raise AdvisorBlockedError(
                    f"advisor {self.args.agent} blocked > {limit_s}"
                )
            if state == "done":
                break

        valid_by_id, bad_ids, reasons = collect_fresh_outputs(
            out_dir, expected_ids, prompt_sent_at
        )
        if bad_ids:
            detail = ", ".join(f"{cid}={reasons[cid]}" for cid in bad_ids)
            _log(f"invalid/missing outputs ({tag}): {detail}; releasing claims")
            self._release(bad_ids)

        records: list[dict[str, Any]] = []
        for task in tasks:
            cid = int(task["cycle_id"])
            ans = valid_by_id.get(cid)
            if ans is None:
                continue
            records.append(
                make_staged_record(task, ans, agent=self.args.agent, tag=tag)
            )
            # Staged answers intentionally keep their 720m lease until lead audit.
            self.active_claimed.discard(cid)

        if records:
            staged_path = append_staged_records(self.root, self.args.agent, records)
            _log(
                f"staged {len(records)}/{len(tasks)} review(s) to {staged_path} "
                "(awaiting lead audit; --apply-responses NOT called)"
            )
        return len(records)

    def run(self) -> int:
        self.root.mkdir(parents=True, exist_ok=True)
        notes_dir = self.root / "notes"
        total_staged = 0
        try:
            for batch_idx in range(1, self.args.max_batches + 1):
                if self.stop_requested:
                    raise ShutdownRequestedError("stop requested")
                tasks = _export_sharded_tasks(
                    shard=self.args.shard,
                    nshard=self.args.nshard,
                    batch=self.args.batch,
                    lease_minutes=self.args.lease_minutes,
                    container=self.args.container,
                    notes_dir=notes_dir,
                )
                if not tasks:
                    _log(f"batch {batch_idx}: export empty; stopping")
                    break
                tag = make_run_tag(agent=self.args.agent)
                _log(
                    f"batch {batch_idx}/{self.args.max_batches} tag={tag} "
                    f"ids={[int(t['cycle_id']) for t in tasks]}"
                )
                total_staged += self._run_one_batch(tasks, tag)
            _log(f"finished; total_staged={total_staged}")
            return 0
        except AdvisorBlockedError as exc:
            _log("STOPPING:", exc)
            return 2
        except ShutdownRequestedError as exc:
            _log("STOPPING cleanly:", exc)
            return 0
        finally:
            if self.active_claimed:
                self._release(sorted(self.active_claimed))


def cmd_run(args: argparse.Namespace) -> int:
    driver = AdvisorRunDriver(args)
    signal.signal(signal.SIGTERM, driver.request_stop)
    signal.signal(signal.SIGINT, driver.request_stop)
    return driver.run()


def cmd_table(args: argparse.Namespace) -> int:
    records = load_staged_records(
        args.root,
        agent=args.agent,
        include_resolved=args.include_applied,
    )
    print(format_audit_table(records))
    return 0


def cmd_apply(args: argparse.Namespace, *, runner=_sh) -> int:
    if bool(args.ids) == bool(args.all_approved):
        raise ValueError("Specify exactly one of --ids or --all-approved")
    approved_ids = (
        parse_id_list(args.ids)
        if args.ids
        else parse_approved_ids_file(args.all_approved)
    )
    staged = load_staged_records(args.root, include_resolved=False)
    payload, missing = select_approved_apply_payload(staged, approved_ids)
    if missing:
        _log(f"warning: approved id(s) missing or invalid in staged: {missing}")
    if not payload:
        print(json.dumps({"applied": 0, "missing": missing}, ensure_ascii=False))
        return 0
    if args.dry_run:
        print(
            json.dumps(
                {
                    "dry_run": True,
                    "count": len(payload),
                    "cycle_ids": [p["cycle_id"] for p in payload],
                    "missing": missing,
                },
                ensure_ascii=False,
            )
        )
        return 0
    cmd = [*_review_cmd(args.container), "--apply-responses", "-"]
    res = runner(cmd, json.dumps(payload, ensure_ascii=False))
    if res.returncode != 0:
        _log(f"apply failed rc={res.returncode}: {res.stderr.strip()[:300]}")
        return 1
    task_map = {
        int(r["cycle_id"]): str(r.get("task_id") or "")
        for r in staged
        if r.get("task_id")
    }
    _append_id_ledger(
        Path(args.root) / "applied.jsonl",
        [int(p["cycle_id"]) for p in payload],
        action="applied",
        task_ids_by_cycle=task_map,
    )
    print(res.stdout.strip())
    return 0


def cmd_reject_staged(args: argparse.Namespace, *, runner=_sh) -> int:
    ids = parse_id_list(args.ids)
    if not ids:
        raise ValueError("--ids must list at least one cycle ID")
    root = Path(args.root)
    ok = release_claims_via_container(ids, container=args.container, runner=runner)
    if args.note:
        for cid in ids:
            _write_lead_note(root / "notes", cid, args.note)
    staged = load_staged_records(root, include_resolved=False)
    task_map = {
        int(r["cycle_id"]): str(r.get("task_id") or "")
        for r in staged
        if r.get("task_id")
    }
    _append_id_ledger(
        root / "rejected.jsonl",
        ids,
        action="rejected",
        note=args.note or "",
        task_ids_by_cycle=task_map,
    )
    print(
        json.dumps(
            {
                "rejected_ids": ids,
                "claims_released": ok,
                "note_saved": bool(args.note),
            },
            ensure_ascii=False,
        )
    )
    return 0 if ok else 1


def cmd_release(args: argparse.Namespace, *, runner=_sh) -> int:
    if args.ids:
        ids = parse_id_list(args.ids)
    else:
        records = load_staged_records(args.root, include_resolved=False)
        ids = [int(r["cycle_id"]) for r in records]
    ok = release_claims_via_container(ids, container=args.container, runner=runner)
    print(json.dumps({"released_ids": ids, "ok": ok}, ensure_ascii=False))
    return 0 if ok else 1


def arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="mode", required=True)

    p_exp = sub.add_parser("export", help="Export sharded complete-only review tasks.")
    p_exp.add_argument("--shard", type=int, default=DEFAULT_SHARD)
    p_exp.add_argument("--nshard", type=int, default=DEFAULT_NSHARD)
    p_exp.add_argument("--batch", type=int, default=DEFAULT_BATCH)
    p_exp.add_argument("--out", required=True)
    p_exp.add_argument("--notes-dir", default=None)
    p_exp.add_argument("--cycle-ids", default=None)
    p_exp.add_argument("--lease-minutes", type=int, default=DEFAULT_LEASE_MINUTES)
    p_exp.add_argument("--container", default=DEFAULT_API_CONTAINER)

    p_run = sub.add_parser("run", help="Drive an advisor pane and stage answers.")
    p_run.add_argument("--pane", required=True)
    p_run.add_argument("--agent", required=True)
    p_run.add_argument("--shard", type=int, default=DEFAULT_SHARD)
    p_run.add_argument("--nshard", type=int, default=DEFAULT_NSHARD)
    p_run.add_argument("--batch", type=int, default=DEFAULT_BATCH)
    p_run.add_argument("--root", required=True)
    p_run.add_argument("--max-batches", type=int, default=DEFAULT_MAX_BATCHES)
    p_run.add_argument("--lease-minutes", type=int, default=DEFAULT_LEASE_MINUTES)
    p_run.add_argument("--container", default=DEFAULT_API_CONTAINER)
    p_run.add_argument(
        "--submit-delay", type=float, default=DEFAULT_SUBMIT_DELAY_SECONDS
    )
    p_run.add_argument(
        "--idle-required", type=float, default=DEFAULT_IDLE_REQUIRED_SECONDS
    )
    p_run.add_argument(
        "--blocked-limit", type=float, default=DEFAULT_BLOCKED_LIMIT_SECONDS
    )
    p_run.add_argument(
        "--wait-timeout", type=float, default=DEFAULT_WAIT_TIMEOUT_SECONDS
    )
    p_run.add_argument("--poll-seconds", type=float, default=DEFAULT_POLL_SECONDS)

    p_tbl = sub.add_parser("table", help="Print compact audit table of staged answers.")
    p_tbl.add_argument("--root", required=True)
    p_tbl.add_argument("--agent", default=None)
    p_tbl.add_argument("--include-applied", action="store_true")

    p_app = sub.add_parser("apply", help="Apply ONLY lead-approved staged answers.")
    p_app.add_argument("--root", required=True)
    p_app.add_argument("--ids", default=None)
    p_app.add_argument("--all-approved", default=None)
    p_app.add_argument("--dry-run", action="store_true")
    p_app.add_argument("--container", default=DEFAULT_API_CONTAINER)

    p_rej = sub.add_parser(
        "reject-staged", help="Release claims and optionally attach a lead note."
    )
    p_rej.add_argument("--root", required=True)
    p_rej.add_argument("--ids", required=True)
    p_rej.add_argument("--note", default="")
    p_rej.add_argument("--container", default=DEFAULT_API_CONTAINER)

    p_rel = sub.add_parser("release", help="Release claims for staged cycles.")
    p_rel.add_argument("--root", required=True)
    p_rel.add_argument("--ids", default=None)
    p_rel.add_argument("--container", default=DEFAULT_API_CONTAINER)

    args = parser.parse_args(argv)
    if args.mode in ("export", "run"):
        validate_shard_args(args.shard, args.nshard)
        if args.batch < 1:
            parser.error("--batch must be >= 1")
        if args.lease_minutes < 1:
            parser.error("--lease-minutes must be >= 1")
    return args


def main(argv: Sequence[str] | None = None) -> int:
    args = arguments(argv)
    dispatch = {
        "export": cmd_export,
        "run": cmd_run,
        "table": cmd_table,
        "apply": cmd_apply,
        "reject-staged": cmd_reject_staged,
        "release": cmd_release,
    }
    return dispatch[args.mode](args)


if __name__ == "__main__":
    raise SystemExit(main())
