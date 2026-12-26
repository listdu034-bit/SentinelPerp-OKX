"""Pure unit tests for ops/claude_cycle_review/okx_advisor_review.py."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import subprocess
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import asyncpg
import pytest

from backend.library import okx_review as rev

REPO_ROOT = Path(__file__).resolve().parents[1]


def _load_driver():
    path = REPO_ROOT / "ops" / "claude_cycle_review" / "okx_advisor_review.py"
    spec = importlib.util.spec_from_file_location("okx_advisor_review", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


SAMPLE_USER_PROMPT = (
    "币种 EDEN，数据范围 12-03 08:00 到 12-16 08:00。\n"
    "程序当前划分：\n"
    "- 起涨：12-10 08:00 0.99 → 最近转折点 P1（12-10 08:00 0.99）\n"
    "- 顶点：12-10 20:00 1.6 → 最近转折点 P2（12-10 20:00 1.6）"
    "（涨 61.6%，用时 12 小时）\n"
    "- 结束：12-11 12:00 1.1 → 最近转折点 P3（12-11 12:00 1.1）"
    "（跌 31.2%，用时 16 小时，结束原因 round_trip）\n\n"
    "转折点：\n"
    "P1 L 12-10 02:00 0.92\n"
    "P2 H 12-10 20:00 1.6\n"
    "P3 L 12-11 12:00 1.1\n"
)


# ---------------------------------------------------------------------------
# 1. Sharding
# ---------------------------------------------------------------------------


def test_sharding_filters_by_modulo_and_releases_others():
    drv = _load_driver()
    assert drv.filter_shard_ids([1, 2, 3, 4, 5, 6], shard=0, nshard=3) == [3, 6]
    assert drv.filter_shard_ids([1, 2, 3, 4, 5, 6], shard=1, nshard=3) == [1, 4]
    assert drv.filter_shard_ids([1, 2, 3, 4, 5, 6], shard=2, nshard=3) == [2, 5]

    tasks = [{"cycle_id": cid, "symbol": f"C{cid}-USDT-SWAP"} for cid in range(1, 8)]
    selected, dropped = drv.filter_shard_tasks(tasks, shard=1, nshard=2, limit=2)
    assert [t["cycle_id"] for t in selected] == [1, 3]
    assert dropped == [2, 4, 5, 6, 7]

    with pytest.raises(ValueError):
        drv.validate_shard_args(2, 2)
    with pytest.raises(ValueError):
        drv.validate_shard_args(0, 0)


# ---------------------------------------------------------------------------
# 2. Schema validation
# ---------------------------------------------------------------------------


def test_answer_schema_validation():
    drv = _load_driver()
    ok_keep = {
        "verdict": "keep",
        "error": "none",
        "start": "P1",
        "top": "P2",
        "end": "P3",
        "reason": "程序边界准确。",
    }
    assert drv.validate_answer_shape(ok_keep) == (True, "")

    ok_adjust = {
        "verdict": "adjust",
        "error": "start",
        "start": "P1",
        "top": "P2",
        "end": "P3",
        "reason": "起涨点前移至真低点。",
    }
    assert drv.validate_answer_shape(ok_adjust) == (True, "")

    ok_reject = {
        "verdict": "reject",
        "error": "rebound",
        "start": "",
        "top": "",
        "end": "",
        "reason": "未创7日收盘新高。",
    }
    assert drv.validate_answer_shape(ok_reject) == (True, "")

    # Bad shapes rejected cleanly
    assert not drv.validate_answer_shape("not a dict")[0]
    assert drv.validate_answer_shape({**ok_keep, "extra": "x"}) == (
        False,
        "extra_keys:extra",
    )
    missing_reason = {k: v for k, v in ok_keep.items() if k != "reason"}
    assert drv.validate_answer_shape(missing_reason) == (False, "missing_keys:reason")
    assert drv.validate_answer_shape({**ok_keep, "verdict": "approve"}) == (
        False,
        "invalid_verdict:approve",
    )
    assert drv.validate_answer_shape({**ok_keep, "error": "typo"}) == (
        False,
        "invalid_error:typo",
    )
    assert drv.validate_answer_shape({**ok_keep, "reason": "   "}) == (
        False,
        "empty_reason",
    )
    assert drv.validate_answer_shape({**ok_adjust, "start": "12-10"}) == (
        False,
        "bad_pivot_id:start",
    )


# ---------------------------------------------------------------------------
# 3. Complete-only filter & export lease + lead note consumption
# ---------------------------------------------------------------------------


def test_complete_only_filter_drops_open_and_non_complete():
    drv = _load_driver()
    tasks = [
        {"cycle_id": 10, "symbol": "A-USDT-SWAP"},
        {"cycle_id": 11, "symbol": "B-USDT-SWAP", "status": "complete"},
        {"cycle_id": 12, "symbol": "C-USDT-SWAP", "status": "open"},
        {"cycle_id": 13, "symbol": "D-USDT-SWAP", "cycle_status": "abandoned"},
        {"cycle_id": 14, "symbol": "E-USDT-SWAP", "end_at": None},
    ]
    kept, dropped = drv.filter_complete_tasks(tasks)
    assert [t["cycle_id"] for t in kept] == [10, 11]
    assert dropped == [12, 13, 14]


def test_export_sharded_tasks_releases_open_and_non_shard_and_appends_note(tmp_path):
    drv = _load_driver()
    notes_dir = tmp_path / "notes"
    drv._write_lead_note(notes_dir, 4, "请重新检查起涨点是否过晚")

    calls: list[tuple[list[str], str | None]] = []

    def _fake_runner(cmd: list[str], inp: str | None = None):
        calls.append((list(cmd), inp))
        if "--export" in cmd:
            exported = [
                {
                    "cycle_id": 2,
                    "symbol": "OPEN-USDT-SWAP",
                    "status": "open",
                    "user_prompt": SAMPLE_USER_PROMPT,
                    "system_prompt": "sys",
                },
                {
                    "cycle_id": 3,
                    "symbol": "OTHER-USDT-SWAP",
                    "status": "complete",
                    "user_prompt": SAMPLE_USER_PROMPT,
                    "system_prompt": "sys",
                },
                {
                    "cycle_id": 4,
                    "symbol": "EDEN-USDT-SWAP",
                    "status": "complete",
                    "user_prompt": SAMPLE_USER_PROMPT,
                    "system_prompt": "sys",
                },
            ]
            return subprocess.CompletedProcess(
                cmd, 0, stdout=json.dumps(exported), stderr=""
            )
        return subprocess.CompletedProcess(cmd, 0, stdout="{}", stderr="")

    selected = drv._export_sharded_tasks(
        shard=0,
        nshard=2,
        batch=2,
        lease_minutes=720,
        container="sentinelperp-api-1",
        notes_dir=notes_dir,
        runner=_fake_runner,
    )
    assert [t["cycle_id"] for t in selected] == [4]
    assert "--lease-minutes" in calls[0][0]
    assert calls[0][0][calls[0][0].index("--lease-minutes") + 1] == "720"
    assert "【主审 Claude 退回说明】" in selected[0]["user_prompt"]
    assert "请重新检查起涨点是否过晚" in selected[0]["user_prompt"]
    assert selected[0]["json_schema"] == drv.VERDICT_JSON_SCHEMA
    assert not (notes_dir / "4.txt").exists()

    # Claims for dropped open cycle (2) and non-shard cycle (3) were released
    assert len(calls) == 2
    assert "--apply-responses" in calls[1][0]
    released = json.loads(calls[1][1] or "[]")
    assert [r["cycle_id"] for r in released] == [2, 3]
    assert all(r["tempfail"] is True for r in released)


# ---------------------------------------------------------------------------
# 4. Staged JSONL format & audit table
# ---------------------------------------------------------------------------


def test_staged_file_format_and_audit_table(tmp_path):
    drv = _load_driver()
    task = {
        "cycle_id": 42,
        "symbol": "EDEN-USDT-SWAP",
        "attempt": 1,
        "stage": "initial",
        "prompt_version": "okx-cycle-review-v1",
        "user_prompt": SAMPLE_USER_PROMPT,
    }
    answer = {
        "verdict": "adjust",
        "error": "start",
        "start": "P1",
        "top": "P2",
        "end": "P3",
        "reason": "真起涨点在 P1。",
    }
    rec = drv.make_staged_record(
        task,
        answer,
        agent="advisor-a",
        tag="r1226120000-advisor-a-99",
        staged_at="2026-12-26T12:00:00+00:00",
    )
    assert rec["cycle_id"] == 42
    assert rec["symbol"] == "EDEN-USDT-SWAP"
    assert rec["task_id"] == "r1226120000-advisor-a-99:42"
    assert rec["answer"] == answer
    assert rec["model"] == "gemini (advisor-a agy)"

    staged_file = drv.append_staged_records(tmp_path, "advisor-a", [rec])
    assert staged_file == tmp_path / "staged" / "advisor-a.jsonl"
    loaded = drv.load_staged_records(tmp_path)
    assert len(loaded) == 1
    assert loaded[0]["cycle_id"] == 42

    table = drv.format_audit_table(loaded)
    assert "42" in table
    assert "EDEN" in table
    assert "61.6%" in table
    assert "31.2%" in table
    assert "adjust" in table
    assert "P1(12-10 02:00 0.92)" in table
    assert "真起涨点在 P1。" in table


# ---------------------------------------------------------------------------
# 5. Apply passes ONLY approved IDs; reject-staged & release
# ---------------------------------------------------------------------------


def test_apply_passes_only_approved_ids_via_ids_and_file(tmp_path):
    drv = _load_driver()
    recs = []
    for cid, verdict in ((10, "keep"), (20, "reject"), (30, "adjust")):
        task = {
            "cycle_id": cid,
            "symbol": f"C{cid}-USDT-SWAP",
            "user_prompt": SAMPLE_USER_PROMPT,
        }
        ans = {
            "verdict": verdict,
            "error": "none" if verdict == "keep" else "start",
            "start": "P1" if verdict != "reject" else "",
            "top": "P2" if verdict != "reject" else "",
            "end": "P3" if verdict != "reject" else "",
            "reason": f"reason {cid}",
        }
        recs.append(
            drv.make_staged_record(
                task,
                ans,
                agent="adv1",
                tag="tag1",
                staged_at=f"2026-12-26T12:00:0{cid // 10}+00:00",
            )
        )
    drv.append_staged_records(tmp_path, "adv1", recs)

    # 1) --ids 10,30 must send ONLY 10 and 30 (never 20!)
    sent: list[dict[str, Any]] = []

    def _fake_apply_runner(cmd: list[str], inp: str | None = None):
        sent.extend(json.loads(inp or "[]"))
        return subprocess.CompletedProcess(
            cmd, 0, stdout=json.dumps({"applied": len(sent)}), stderr=""
        )

    args_ids = drv.arguments(["apply", "--root", str(tmp_path), "--ids", "10,30"])
    rc = drv.cmd_apply(args_ids, runner=_fake_apply_runner)
    assert rc == 0
    assert [item["cycle_id"] for item in sent] == [10, 30]
    assert all(item["model"] == "gemini (adv1 agy)" for item in sent)
    assert sent[0]["response"]["verdict"] == "keep"
    assert sent[1]["response"]["verdict"] == "adjust"

    # 10 and 30 are now recorded applied; only 20 remains pending in table
    remaining = drv.load_staged_records(tmp_path)
    assert [r["cycle_id"] for r in remaining] == [20]

    # 2) --all-approved FILE (with comments) sends ONLY 20
    approved_file = tmp_path / "approved.txt"
    approved_file.write_text("# lead approved\n20\n999 # missing\n", encoding="utf-8")
    sent2: list[dict[str, Any]] = []

    def _fake_apply_runner2(cmd: list[str], inp: str | None = None):
        sent2.extend(json.loads(inp or "[]"))
        return subprocess.CompletedProcess(
            cmd, 0, stdout=json.dumps({"applied": len(sent2)}), stderr=""
        )

    args_file = drv.arguments(
        ["apply", "--root", str(tmp_path), "--all-approved", str(approved_file)]
    )
    assert drv.cmd_apply(args_file, runner=_fake_apply_runner2) == 0
    assert [item["cycle_id"] for item in sent2] == [20]
    assert drv.load_staged_records(tmp_path) == []


def test_reject_staged_and_release_modes(tmp_path):
    drv = _load_driver()
    task = {
        "cycle_id": 77,
        "symbol": "BICO-USDT-SWAP",
        "user_prompt": SAMPLE_USER_PROMPT,
    }
    ans = {
        "verdict": "keep",
        "error": "none",
        "start": "P1",
        "top": "P2",
        "end": "P3",
        "reason": "ok",
    }
    rec = drv.make_staged_record(
        task, ans, agent="adv2", tag="t1", staged_at="2026-12-26T12:00:00+00:00"
    )
    drv.append_staged_records(tmp_path, "adv2", [rec])

    released_payloads: list[list[dict[str, Any]]] = []

    def _fake_runner(cmd: list[str], inp: str | None = None):
        released_payloads.append(json.loads(inp or "[]"))
        return subprocess.CompletedProcess(cmd, 0, stdout="{}", stderr="")

    # release releases all pending staged IDs
    rel_args = drv.arguments(["release", "--root", str(tmp_path)])
    assert drv.cmd_release(rel_args, runner=_fake_runner) == 0
    assert [x["cycle_id"] for x in released_payloads[-1]] == [77]

    # reject-staged releases claim, writes lead note, and clears from pending
    rej_args = drv.arguments(
        [
            "reject-staged",
            "--root",
            str(tmp_path),
            "--ids",
            "77",
            "--note",
            "起点在插针上",
        ]
    )
    assert drv.cmd_reject_staged(rej_args, runner=_fake_runner) == 0
    assert [x["cycle_id"] for x in released_payloads[-1]] == [77]
    assert (tmp_path / "notes" / "77.txt").read_text(encoding="utf-8") == "起点在插针上"
    assert drv.load_staged_records(tmp_path) == []


# ---------------------------------------------------------------------------
# 6. Wait-loop safety, fresh outputs, and okx_review --lease-minutes CLI
# ---------------------------------------------------------------------------


def test_wait_loop_safety_and_fresh_output_collection(tmp_path):
    drv = _load_driver()
    assert drv.build_submit_cmd("w4:p1") == [
        "herdr",
        "pane",
        "send-keys",
        "w4:p1",
        "alt+m",
    ]
    assert drv.parse_advisor_status('{"agent_status": "working"}') == "working"
    assert drv.parse_advisor_status("agent_status: blocked") == "blocked"
    assert (
        drv.evaluate_wait_state(
            expected_ids={1},
            fresh_ids={1},
            agent_status="idle",
            idle_seconds=30.0,
            blocked_seconds=0.0,
        )
        == "done"
    )
    assert (
        drv.evaluate_wait_state(
            expected_ids={1},
            fresh_ids=set(),
            agent_status="blocked",
            idle_seconds=0.0,
            blocked_seconds=121.0,
        )
        == "blocked_abort"
    )

    prompt_t = 1_700_000_000.0
    stale = tmp_path / "1.json"
    stale.write_text(
        '{"verdict":"keep","error":"none","start":"P1",'
        '"top":"P2","end":"P3","reason":"ok"}'
    )
    os.utime(stale, (prompt_t - 10, prompt_t - 10))

    good = tmp_path / "2.json"
    good.write_text(
        '```json\n{"verdict":"keep","error":"none","start":"P1",'
        '"top":"P2","end":"P3","reason":"ok"}\n```'
    )
    os.utime(good, (prompt_t + 5, prompt_t + 5))

    bad_schema = tmp_path / "3.json"
    bad_schema.write_text('{"verdict":"keep"}')
    os.utime(bad_schema, (prompt_t + 5, prompt_t + 5))

    valid, bad, reasons = drv.collect_fresh_outputs(tmp_path, [1, 2, 3, 4], prompt_t)
    assert list(valid.keys()) == [2]
    assert bad == [1, 3, 4]
    assert reasons[1] == "stale_mtime"
    assert reasons[3].startswith("missing_keys:")
    assert reasons[4] == "missing"


def test_okx_review_cli_lease_minutes_flag(monkeypatch):
    captured: dict[str, Any] = {}

    class _FakeSecret:
        def get_secret_value(self) -> str:
            return "postgresql://u:p@localhost/db"

    class _FakePool:
        async def close(self) -> None:
            pass

    async def _fake_create_pool(**kwargs: Any):
        return _FakePool()

    async def _fake_export(pool: Any, limit: int, **kwargs: Any):
        captured["limit"] = limit
        captured["kwargs"] = kwargs
        return []

    monkeypatch.setattr(
        rev, "get_settings", lambda: SimpleNamespace(database_url=_FakeSecret())
    )
    monkeypatch.setattr(asyncpg, "create_pool", _fake_create_pool)
    monkeypatch.setattr(rev, "export_review_tasks", _fake_export)

    # Default omitted -> unchanged CLAIM_LEASE_DURATION (30m)
    args_default = rev.arguments(["--export", "3"])
    assert asyncio.run(rev._run_cli(args_default)) == 0
    assert captured["kwargs"]["lease_duration"] == timedelta(minutes=30)

    # Explicit --lease-minutes 720 -> 720m lease
    args_720 = rev.arguments(["--export", "3", "--lease-minutes", "720"])
    assert asyncio.run(rev._run_cli(args_720)) == 0
    assert captured["kwargs"]["lease_duration"] == timedelta(minutes=720)
