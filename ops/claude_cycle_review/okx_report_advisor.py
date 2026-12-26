#!/usr/bin/env python3
"""Host-side advisor driver for OKX v3 deep cycle reports.

Drives one or more `agy` advisor panes (own quota, no Claude) to write deep
cycle reports for complete, reviewed OKX v3 cycles via
``python -m backend.library.okx_reports`` inside ``sentinelperp-api-1``.

Concurrency is coordinated strictly by DB claims inside ``okx_reports`` (no
sharding needed). Written reports pass deterministic lint in ``okx_reports``
into ``written`` status and remain hidden until lead Claude runs ``--approve``.

Safety guarantees:
- Complete cycles only: drops any task explicitly marked non-complete and
  releases its claim.
- Never auto-answers permission dialogs: the only pane key sent is a single
  ``alt+m`` submit key after ``herdr agent prompt``. If the advisor stays
  ``blocked`` > 2 minutes, releases active claims and stops (exit code 2).
- Waits until all expected ``<root>/out/<cycle_id>.json`` files exist with
  ``mtime > prompt_sent_at`` AND the advisor agent is idle
  (``agent_status != 'working'``) for 30s before reading.
- Releases claims via ``--release <ids>`` on SIGTERM/SIGINT, blocked advisor,
  prompt failure, missing/invalid advisor JSON, or leftover batch IDs.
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
from pathlib import Path
from typing import Any

DEFAULT_API_CONTAINER = "sentinelperp-api-1"
DEFAULT_BATCH = 3
DEFAULT_MAX_BATCHES = 10
DEFAULT_SUBMIT_DELAY_SECONDS = 4.0
DEFAULT_IDLE_REQUIRED_SECONDS = 30.0
DEFAULT_BLOCKED_LIMIT_SECONDS = 120.0
DEFAULT_WAIT_TIMEOUT_SECONDS = 1500.0
DEFAULT_POLL_SECONDS = 10.0

_CODE_FENCE_RE = re.compile(r"^```(?:json)?\s*|\s*```$", re.IGNORECASE)
_STATUS_KV_RE = re.compile(
    r'"?agent_status"?\s*[:=]\s*"?([a-zA-Z_-]+)"?', re.IGNORECASE
)


class AdvisorBlockedError(RuntimeError):
    """Raised when the advisor pane stays blocked past the allowed limit."""


class ShutdownRequestedError(RuntimeError):
    """Raised on SIGTERM/SIGINT so active claims are released cleanly."""


# ---------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------


def default_advisor_model(agent: str) -> str:
    """Return canonical advisor writer model label ``gemini (<agent> agy)``."""
    name = (agent or "advisor").strip() or "advisor"
    return f"gemini ({name} agy)"


def make_run_tag(
    now: float | None = None,
    pid: int | None = None,
    agent: str | None = None,
) -> str:
    """Return a collision-free batch tag for parallel/restarted runs."""
    ts = time.strftime("r%m%d%H%M%S", time.gmtime(now))
    proc_id = os.getpid() if pid is None else int(pid)
    if agent:
        slug = re.sub(r"[^a-zA-Z0-9_-]+", "-", agent.strip()).strip("-")
        if slug:
            return f"{ts}-{slug}-{proc_id}"
    return f"{ts}-{proc_id}"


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


def build_submit_cmd(pane: str) -> list[str]:
    """Return the herdr command to submit a queued prompt in an agy pane."""
    target = pane.strip()
    if not target:
        raise ValueError("pane must be non-empty")
    return ["herdr", "pane", "send-keys", target, "alt+m"]


def build_report_prompt(input_paths: Sequence[str], out_dir: str) -> str:
    """Build explicit file-scoped advisor prompt for OKX v3 report writing."""
    in_list = " ".join(input_paths)
    return (
        "OKX v3 deep cycle report task (not a code review). "
        "Read ONLY these files (do NOT list any folder, do NOT run any shell "
        f"command): {in_list} . "
        "Each file contains system_prompt (your rules — follow them strictly), "
        "user_prompt (the OKX cycle data pack and instructions), and json_schema. "
        "For each input file, write ONE valid JSON object matching its "
        f"json_schema to {out_dir}/<cycle_id>.json "
        "(pure JSON only, no markdown fences). "
        "Write in simplified Chinese, short and concrete like a trader's note. "
        "Cite only numbers present in the pack; never invent numbers or make "
        "predictions/trade advice; write 数据不足以判断 when data cannot tell. "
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


def extract_required_keys(task: Mapping[str, Any] | None) -> list[str]:
    """Extract required top-level keys dynamically from a task's json_schema."""
    if not isinstance(task, Mapping):
        return []
    schema = task.get("json_schema")
    if not isinstance(schema, Mapping):
        return []
    req = schema.get("required")
    if not isinstance(req, list):
        return []
    return [str(k) for k in req if isinstance(k, str) and k.strip()]


def validate_output_against_schema(
    obj: Any,
    task: Mapping[str, Any] | None = None,
) -> tuple[bool, str]:
    """Check advisor output is a JSON object with all keys required by json_schema."""
    if not isinstance(obj, Mapping):
        return False, "non_object_json"
    required = extract_required_keys(task)
    if required:
        missing = [k for k in required if k not in obj]
        if missing:
            return False, f"missing_required:{','.join(missing)}"
    return True, ""


def collect_fresh_outputs(
    out_dir: str | Path,
    expected_ids: Sequence[int],
    prompt_mtime: float,
    *,
    tasks_by_id: Mapping[int, Mapping[str, Any]] | None = None,
) -> tuple[dict[int, dict[str, Any]], list[int], dict[int, str]]:
    """Read advisor JSON objects newer than ``prompt_mtime`` matching json_schema."""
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
        task = tasks_by_id.get(cid) if tasks_by_id is not None else None
        ok, err = validate_output_against_schema(parsed, task)
        if not ok:
            bad.append(cid)
            reasons[cid] = err
            continue
        valid[cid] = dict(parsed)
    return valid, bad, reasons


def build_apply_payload(
    tasks: Sequence[Mapping[str, Any]],
    outputs_by_id: Mapping[int, Mapping[str, Any]],
    *,
    agent: str,
    model: str | None = None,
) -> list[dict[str, Any]]:
    """Build ``okx_reports --apply-responses -`` JSON payload for valid outputs."""
    writer_model = (model or "").strip() or default_advisor_model(agent)
    payload: list[dict[str, Any]] = []
    for task in tasks:
        cid = int(task["cycle_id"])
        resp = outputs_by_id.get(cid)
        if resp is None:
            continue
        payload.append(
            {
                "cycle_id": cid,
                "task_id": str(task["task_id"])
                if task.get("task_id") is not None
                else None,
                "response": dict(resp),
                "model": writer_model,
            }
        )
    return payload


def parse_apply_result(raw_stdout: str) -> dict[str, Any]:
    """Parse ``okx_reports --apply-responses`` JSON result cleanly."""
    text = (raw_stdout or "").strip()
    if not text:
        return {"processed": 0, "written": 0, "lint_failed": [], "skipped": 0}
    doc = json.loads(text)
    if not isinstance(doc, dict):
        raise ValueError("apply-responses output must be a JSON object")
    lint_failed = doc.get("lint_failed")
    return {
        "processed": int(doc.get("processed") or 0),
        "written": int(doc.get("written") or 0),
        "lint_failed": lint_failed if isinstance(lint_failed, list) else [],
        "skipped": int(doc.get("skipped") or 0),
    }


def format_lint_failures(lint_failed: Sequence[Mapping[str, Any]]) -> list[str]:
    """Format per-cycle lint failures into concise diagnostic lines."""
    lines: list[str] = []
    for item in lint_failed:
        cid = item.get("cycle_id")
        errs = item.get("errors")
        if isinstance(errs, list):
            err_str = "; ".join(str(e) for e in errs)
        else:
            err_str = str(errs or "lint_failed")
        lines.append(f"lint_failed cycle_id={cid}: {err_str}")
    return lines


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


# ---------------------------------------------------------------------------
# Host I/O helpers (docker exec & herdr subprocess wrappers)
# ---------------------------------------------------------------------------


def _log(*parts: Any) -> None:
    stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    print(stamp, "[okx_report_advisor]", *parts, file=sys.stderr, flush=True)


def _sh(cmd: Sequence[str], inp: str | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(list(cmd), input=inp, capture_output=True, text=True)


def _reports_cmd(container: str) -> list[str]:
    return [
        "docker",
        "exec",
        "-i",
        container,
        "python",
        "-m",
        "backend.library.okx_reports",
    ]


def build_export_cmd(
    *,
    container: str,
    batch: int,
    lease_minutes: int | None = None,
    cycle_ids: Sequence[int] | None = None,
) -> list[str]:
    """Build the ``okx_reports --export`` docker exec command."""
    cmd = [*_reports_cmd(container), "--export", str(max(1, int(batch)))]
    if lease_minutes is not None:
        cmd.extend(["--lease-minutes", str(int(lease_minutes))])
    if cycle_ids:
        cmd.extend(["--cycle-ids", ",".join(str(int(x)) for x in cycle_ids)])
    return cmd


def build_release_cmd(container: str, cycle_ids: Sequence[int]) -> list[str]:
    """Build the ``okx_reports --release 1,2`` docker exec command."""
    ids_csv = ",".join(str(int(x)) for x in sorted({int(x) for x in cycle_ids}))
    return [*_reports_cmd(container), "--release", ids_csv]


def release_claims_via_container(
    cycle_ids: Sequence[int],
    *,
    container: str = DEFAULT_API_CONTAINER,
    runner=_sh,
) -> bool:
    """Release report claims via ``okx_reports --release 1,2``."""
    ids = sorted({int(x) for x in cycle_ids})
    if not ids:
        return True
    cmd = build_release_cmd(container, ids)
    res = runner(cmd, None)
    if res.returncode != 0:
        err = (res.stderr or "").strip()[:200]
        _log(f"release failed ids={ids} rc={res.returncode}: {err}")
        return False
    _log(f"released claims ids={ids}")
    return True


def export_report_tasks(
    *,
    container: str,
    batch: int,
    lease_minutes: int | None = None,
    cycle_ids: Sequence[int] | None = None,
    runner=_sh,
) -> list[dict[str, Any]]:
    """Export complete-only report tasks from ``okx_reports`` (no sharding)."""
    cmd = build_export_cmd(
        container=container,
        batch=batch,
        lease_minutes=lease_minutes,
        cycle_ids=cycle_ids,
    )
    res = runner(cmd, None)
    if res.returncode != 0:
        err = (res.stderr or "").strip()[:300]
        raise RuntimeError(f"okx_reports --export failed rc={res.returncode}: {err}")
    raw_text = (res.stdout or "").strip()
    if not raw_text:
        return []
    raw_tasks = json.loads(raw_text)
    if not isinstance(raw_tasks, list):
        raise RuntimeError("okx_reports --export returned non-list JSON")

    kept, dropped = filter_complete_tasks(raw_tasks)
    if dropped:
        _log(f"dropped non-complete report task(s) ids={dropped}")
        release_claims_via_container(dropped, container=container, runner=runner)
    return kept


def apply_report_responses(
    payload: Sequence[Mapping[str, Any]],
    *,
    container: str = DEFAULT_API_CONTAINER,
    runner=_sh,
) -> dict[str, Any]:
    """Send advisor JSON responses to ``okx_reports --apply-responses -``."""
    if not payload:
        return {"processed": 0, "written": 0, "lint_failed": [], "skipped": 0}
    cmd = [*_reports_cmd(container), "--apply-responses", "-"]
    res = runner(cmd, json.dumps(list(payload), ensure_ascii=False))
    if res.returncode != 0:
        err = (res.stderr or "").strip()[:300]
        raise RuntimeError(
            f"okx_reports --apply-responses failed rc={res.returncode}: {err}"
        )
    summary = parse_apply_result(res.stdout)
    for line in format_lint_failures(summary["lint_failed"]):
        _log(line)
    return summary


# ---------------------------------------------------------------------------
# Stateful run driver
# ---------------------------------------------------------------------------


class ReportAdvisorDriver:
    """Loop: export -> prompt advisor pane -> wait -> read -> apply-responses."""

    def __init__(self, args: argparse.Namespace, *, runner=_sh) -> None:
        self.args = args
        self.root = Path(args.root)
        self.runner = runner
        self.stop_requested = False
        self.active_claimed: set[int] = set()

    def request_stop(self, signum: int, _frame: Any) -> None:
        _log(f"received signal {signum}; releasing active claims and stopping")
        self.stop_requested = True

    def _release(self, cycle_ids: Sequence[int]) -> None:
        ids = sorted({int(x) for x in cycle_ids})
        if not ids:
            return
        release_claims_via_container(
            ids, container=self.args.container, runner=self.runner
        )
        self.active_claimed.difference_update(ids)

    def _run_one_batch(
        self, tasks: Sequence[dict[str, Any]], tag: str
    ) -> dict[str, Any]:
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
        msg = build_report_prompt(input_paths, str(out_dir))
        prompted = False
        for attempt in range(1, 4):
            res = self.runner(["herdr", "agent", "prompt", self.args.agent, msg], None)
            if res.returncode == 0:
                prompted = True
                break
            err = (res.stderr or "").strip()[:200]
            _log(f"herdr prompt attempt={attempt} failed: {err}")
            time.sleep(3)
        if not prompted:
            _log(f"failed to prompt {self.args.agent}; releasing ids={expected_ids}")
            self._release(expected_ids)
            return {"processed": 0, "written": 0, "lint_failed": [], "skipped": 0}

        if self.args.submit_delay > 0:
            time.sleep(self.args.submit_delay)
        submitted = False
        for attempt in range(1, 3):
            sub = self.runner(build_submit_cmd(self.args.pane), None)
            if sub.returncode == 0:
                submitted = True
                break
            err = (sub.stderr or "").strip()[:200]
            _log(
                f"herdr alt+m attempt={attempt} failed "
                f"pane={self.args.pane}: {err}"
            )
            if attempt < 2 and self.args.submit_delay > 0:
                time.sleep(min(2.0, self.args.submit_delay))
        if not submitted:
            _log(
                f"submit key failed for pane={self.args.pane}; "
                f"releasing ids={expected_ids}"
            )
            self._release(expected_ids)
            return {"processed": 0, "written": 0, "lint_failed": [], "skipped": 0}

        expected_set = set(expected_ids)
        deadline = time.time() + self.args.wait_timeout
        idle_since: float | None = None
        blocked_since: float | None = None

        while time.time() < deadline:
            if self.stop_requested:
                raise ShutdownRequestedError("stop requested")
            time.sleep(self.args.poll_seconds)
            now_ts = time.time()
            st_res = self.runner(["herdr", "agent", "get", self.args.agent], None)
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

        tasks_by_id = {int(t["cycle_id"]): t for t in tasks}
        valid_by_id, bad_ids, reasons = collect_fresh_outputs(
            out_dir, expected_ids, prompt_sent_at, tasks_by_id=tasks_by_id
        )
        if bad_ids:
            detail = ", ".join(f"{cid}={reasons[cid]}" for cid in bad_ids)
            _log(f"missing/invalid outputs ({tag}): {detail}; releasing claims")
            self._release(bad_ids)

        payload = build_apply_payload(
            tasks, valid_by_id, agent=self.args.agent, model=self.args.model
        )
        if not payload:
            return {"processed": 0, "written": 0, "lint_failed": [], "skipped": 0}

        summary = apply_report_responses(
            payload, container=self.args.container, runner=self.runner
        )
        applied_ids = [int(item["cycle_id"]) for item in payload]
        self.active_claimed.difference_update(applied_ids)
        _log(
            f"applied ({tag}): processed={summary['processed']} "
            f"written={summary['written']} "
            f"lint_failed={len(summary['lint_failed'])} "
            f"skipped={summary['skipped']}"
        )
        return summary

    def run(self) -> int:
        self.root.mkdir(parents=True, exist_ok=True)
        cids = parse_id_list(self.args.cycle_ids) if self.args.cycle_ids else None
        total_written = 0
        total_lint_failed = 0
        try:
            for batch_idx in range(1, self.args.max_batches + 1):
                if self.stop_requested:
                    raise ShutdownRequestedError("stop requested")
                tasks = export_report_tasks(
                    container=self.args.container,
                    batch=self.args.batch,
                    lease_minutes=self.args.lease_minutes,
                    cycle_ids=cids,
                    runner=self.runner,
                )
                if not tasks:
                    _log(f"batch {batch_idx}: export empty; stopping")
                    break
                tag = make_run_tag(agent=self.args.agent)
                batch_ids = [int(t["cycle_id"]) for t in tasks]
                _log(
                    f"batch {batch_idx}/{self.args.max_batches} "
                    f"tag={tag} ids={batch_ids}"
                )
                summary = self._run_one_batch(tasks, tag)
                total_written += summary["written"]
                total_lint_failed += len(summary["lint_failed"])
                leftover = [cid for cid in batch_ids if cid in self.active_claimed]
                if leftover:
                    self._release(leftover)
            _log(
                f"finished; total_written={total_written} "
                f"total_lint_failed={total_lint_failed}"
            )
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


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def cmd_run(args: argparse.Namespace) -> int:
    driver = ReportAdvisorDriver(args)
    signal.signal(signal.SIGTERM, driver.request_stop)
    signal.signal(signal.SIGINT, driver.request_stop)
    return driver.run()


def cmd_release(args: argparse.Namespace, *, runner=_sh) -> int:
    ids = parse_id_list(args.ids)
    if not ids:
        raise ValueError("--ids must list at least one cycle ID")
    ok = release_claims_via_container(ids, container=args.container, runner=runner)
    print(json.dumps({"released_ids": ids, "ok": ok}, ensure_ascii=False))
    return 0 if ok else 1


def cmd_status(args: argparse.Namespace, *, runner=_sh) -> int:
    res = runner([*_reports_cmd(args.container), "--status"], None)
    if res.returncode != 0:
        err = (res.stderr or "").strip()[:300]
        _log(f"status failed rc={res.returncode}: {err}")
        return 1
    print(res.stdout.strip())
    return 0


def arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="mode", required=True)

    p_run = sub.add_parser("run", help="Drive an advisor pane to write OKX v3 reports.")
    p_run.add_argument("--pane", required=True)
    p_run.add_argument("--agent", required=True)
    p_run.add_argument(
        "--model",
        default=None,
        help="Writer model label (default: 'gemini (<agent> agy)').",
    )
    p_run.add_argument("--batch", type=int, default=DEFAULT_BATCH)
    p_run.add_argument("--max-batches", type=int, default=DEFAULT_MAX_BATCHES)
    p_run.add_argument("--root", required=True)
    p_run.add_argument("--lease-minutes", type=int, default=None)
    p_run.add_argument("--cycle-ids", default=None)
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

    p_rel = sub.add_parser("release", help="Release report claims for cycle IDs.")
    p_rel.add_argument("--ids", required=True)
    p_rel.add_argument("--container", default=DEFAULT_API_CONTAINER)

    p_st = sub.add_parser("status", help="Show OKX v3 report pipeline status counts.")
    p_st.add_argument("--container", default=DEFAULT_API_CONTAINER)

    args = parser.parse_args(argv)
    if args.mode == "run":
        if args.batch < 1:
            parser.error("--batch must be >= 1")
        if args.max_batches < 1:
            parser.error("--max-batches must be >= 1")
        if args.lease_minutes is not None and args.lease_minutes < 1:
            parser.error("--lease-minutes must be >= 1")
        if not (args.model or "").strip():
            args.model = default_advisor_model(args.agent)
    return args


def main(argv: Sequence[str] | None = None) -> int:
    args = arguments(argv)
    dispatch = {
        "run": cmd_run,
        "release": cmd_release,
        "status": cmd_status,
    }
    return dispatch[args.mode](args)


if __name__ == "__main__":
    raise SystemExit(main())
