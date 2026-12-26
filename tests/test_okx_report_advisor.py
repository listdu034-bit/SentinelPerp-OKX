"""Pure unit tests for ops/claude_cycle_review/okx_report_advisor.py."""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]


def _load_driver():
    path = REPO_ROOT / "ops" / "claude_cycle_review" / "okx_report_advisor.py"
    spec = importlib.util.spec_from_file_location("okx_report_advisor", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_command_builders_and_no_sharding():
    drv = _load_driver()
    args = drv.arguments(
        [
            "run",
            "--pane",
            "w4:p1",
            "--agent",
            "advisor-a",
            "--batch",
            "2",
            "--max-batches",
            "5",
            "--root",
            "/tmp/okx-reports",
        ]
    )
    assert args.mode == "run"
    assert args.pane == "w4:p1"
    assert args.agent == "advisor-a"
    assert args.model == "gemini (advisor-a agy)"
    assert args.batch == 2
    assert args.max_batches == 5
    assert not hasattr(args, "shard")
    assert not hasattr(args, "nshard")

    args_custom_model = drv.arguments(
        [
            "run",
            "--pane",
            "w4:p1",
            "--agent",
            "advisor-a",
            "--model",
            "gemini-pro-custom",
            "--root",
            "/tmp/okx-reports",
        ]
    )
    assert args_custom_model.model == "gemini-pro-custom"

    assert drv.build_export_cmd(
        container="sentinelperp-api-1",
        batch=3,
        lease_minutes=60,
        cycle_ids=[10, 20],
    ) == [
        "docker",
        "exec",
        "-i",
        "sentinelperp-api-1",
        "python",
        "-m",
        "backend.library.okx_reports",
        "--export",
        "3",
        "--lease-minutes",
        "60",
        "--cycle-ids",
        "10,20",
    ]
    assert drv.build_release_cmd("sentinelperp-api-1", [9, 3, 9]) == [
        "docker",
        "exec",
        "-i",
        "sentinelperp-api-1",
        "python",
        "-m",
        "backend.library.okx_reports",
        "--release",
        "3,9",
    ]
    assert drv.build_submit_cmd("w4:p2") == [
        "herdr",
        "pane",
        "send-keys",
        "w4:p2",
        "alt+m",
    ]
    assert drv.default_advisor_model("advisor-b") == "gemini (advisor-b agy)"


def test_complete_only_filter_drops_and_releases_non_complete():
    drv = _load_driver()
    calls: list[list[str]] = []

    def _fake_runner(cmd: list[str], inp: str | None = None):
        calls.append(list(cmd))
        if "--export" in cmd:
            tasks = [
                {
                    "cycle_id": 11,
                    "symbol": "EDEN-USDT-SWAP",
                    "task_id": "t-11",
                    "prompt_version": "okx-report-v1",
                    "system_prompt": "sys",
                    "user_prompt": "pack",
                    "json_schema": {"type": "object"},
                },
                {
                    "cycle_id": 12,
                    "symbol": "OPEN-USDT-SWAP",
                    "status": "open",
                    "task_id": "t-12",
                },
                {
                    "cycle_id": 13,
                    "symbol": "NOEND-USDT-SWAP",
                    "end_at": None,
                    "task_id": "t-13",
                },
            ]
            return subprocess.CompletedProcess(
                cmd, 0, stdout=json.dumps(tasks), stderr=""
            )
        return subprocess.CompletedProcess(cmd, 0, stdout="{}", stderr="")

    kept = drv.export_report_tasks(
        container="sentinelperp-api-1",
        batch=3,
        runner=_fake_runner,
    )
    assert [t["cycle_id"] for t in kept] == [11]
    assert len(calls) == 2
    assert calls[1][-2:] == ["--release", "12,13"]


def test_collect_fresh_outputs_and_apply_payload(tmp_path):
    drv = _load_driver()
    prompt_t = 1_700_000_000.0

    stale = tmp_path / "1.json"
    stale.write_text('{"one_liner":"old"}', encoding="utf-8")
    os.utime(stale, (prompt_t - 5, prompt_t - 5))

    good = tmp_path / "2.json"
    good.write_text(
        '```json\n{"one_liner":"逼空拉升后回落","phases":[],'
        '"post_end_state":"已回落"}\n```',
        encoding="utf-8",
    )
    os.utime(good, (prompt_t + 5, prompt_t + 5))

    non_obj = tmp_path / "3.json"
    non_obj.write_text("[1, 2, 3]", encoding="utf-8")
    os.utime(non_obj, (prompt_t + 5, prompt_t + 5))

    missing_req = tmp_path / "5.json"
    missing_req.write_text('{"one_liner":"only one key"}', encoding="utf-8")
    os.utime(missing_req, (prompt_t + 5, prompt_t + 5))

    tasks_by_id = {
        2: {
            "cycle_id": 2,
            "task_id": "tok-2",
            "json_schema": {
                "type": "object",
                "required": ["one_liner", "phases", "post_end_state"],
            },
        },
        5: {
            "cycle_id": 5,
            "task_id": "tok-5",
            "json_schema": {
                "type": "object",
                "required": ["one_liner", "phases", "post_end_state"],
            },
        },
    }
    valid, bad, reasons = drv.collect_fresh_outputs(
        tmp_path, [1, 2, 3, 4, 5], prompt_t, tasks_by_id=tasks_by_id
    )
    assert list(valid.keys()) == [2]
    assert valid[2]["one_liner"] == "逼空拉升后回落"
    assert bad == [1, 3, 4, 5]
    assert reasons[1] == "stale_mtime"
    assert reasons[3] == "non_object_json"
    assert reasons[4] == "missing"
    assert reasons[5] == "missing_required:phases,post_end_state"

    tasks = [
        {"cycle_id": 2, "task_id": "tok-2", "symbol": "BICO-USDT-SWAP"},
        {"cycle_id": 5, "task_id": "tok-5", "symbol": "EDEN-USDT-SWAP"},
    ]
    payload = drv.build_apply_payload(
        tasks, valid, agent="adv-1", model="gemini (adv-1 agy)"
    )
    assert payload == [
        {
            "cycle_id": 2,
            "task_id": "tok-2",
            "response": {
                "one_liner": "逼空拉升后回落",
                "phases": [],
                "post_end_state": "已回落",
            },
            "model": "gemini (adv-1 agy)",
        }
    ]


def test_apply_responses_parses_and_formats_lint_failures(capsys):
    drv = _load_driver()
    captured: dict[str, Any] = {}

    def _fake_runner(cmd: list[str], inp: str | None = None):
        captured["cmd"] = list(cmd)
        captured["stdin"] = json.loads(inp or "[]")
        out = {
            "processed": 2,
            "written": 1,
            "lint_failed": [
                {"cycle_id": 22, "errors": ["number_mismatch: 99%", "forbidden_phrase"]}
            ],
            "skipped": 0,
        }
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(out), stderr="")

    summary = drv.apply_report_responses(
        [
            {"cycle_id": 21, "task_id": "t21", "response": {}, "model": "m"},
            {"cycle_id": 22, "task_id": "t22", "response": {}, "model": "m"},
        ],
        container="sentinelperp-api-1",
        runner=_fake_runner,
    )
    assert captured["cmd"][-2:] == ["--apply-responses", "-"]
    assert summary["written"] == 1
    assert len(summary["lint_failed"]) == 1
    stderr = capsys.readouterr().err
    assert "lint_failed cycle_id=22: number_mismatch: 99%; forbidden_phrase" in stderr


def test_wait_loop_state_transitions():
    drv = _load_driver()
    assert drv.parse_advisor_status('{"agent_status": "idle"}') == "idle"
    assert drv.parse_advisor_status("agent_status=blocked") == "blocked"
    assert (
        drv.evaluate_wait_state(
            expected_ids={1, 2},
            fresh_ids={1, 2},
            agent_status="idle",
            idle_seconds=29.0,
            blocked_seconds=0.0,
        )
        == "wait"
    )
    assert (
        drv.evaluate_wait_state(
            expected_ids={1, 2},
            fresh_ids={1, 2},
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


def test_driver_run_happy_path_and_blocked_abort(tmp_path):
    drv = _load_driver()
    calls: list[tuple[list[str], str | None]] = []
    export_count = 0

    def _happy_runner(cmd: list[str], inp: str | None = None):
        nonlocal export_count
        calls.append((list(cmd), inp))
        if "--export" in cmd:
            export_count += 1
            if export_count > 1:
                return subprocess.CompletedProcess(cmd, 0, stdout="[]", stderr="")
            tasks = [
                {
                    "cycle_id": 101,
                    "symbol": "BICO-USDT-SWAP",
                    "task_id": "rep-101",
                    "prompt_version": "okx-report-v1",
                    "system_prompt": "rules",
                    "user_prompt": "pack-101",
                    "json_schema": {"type": "object", "required": ["one_liner"]},
                },
                {
                    "cycle_id": 102,
                    "symbol": "EDEN-USDT-SWAP",
                    "task_id": "rep-102",
                    "prompt_version": "okx-report-v1",
                    "system_prompt": "rules",
                    "user_prompt": "pack-102",
                    "json_schema": {
                        "type": "object",
                        "required": ["one_liner", "phases"],
                    },
                },
            ]
            return subprocess.CompletedProcess(
                cmd, 0, stdout=json.dumps(tasks), stderr=""
            )
        if cmd[:3] == ["herdr", "agent", "prompt"]:
            # 101 matches json_schema; 102 misses required 'phases' -> released!
            out_dir = tmp_path / "out"
            out_dir.mkdir(parents=True, exist_ok=True)
            f101 = out_dir / "101.json"
            f101.write_text('{"one_liner":"ok"}', encoding="utf-8")
            future = os.path.getmtime(f101) + 5.0
            os.utime(f101, (future, future))
            f102 = out_dir / "102.json"
            f102.write_text('{"one_liner":"missing phases"}', encoding="utf-8")
            os.utime(f102, (future, future))
            return subprocess.CompletedProcess(cmd, 0, stdout="ok", stderr="")
        if cmd[:3] == ["herdr", "agent", "get"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout='{"agent_status":"idle"}', stderr=""
            )
        if "--apply-responses" in cmd:
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps(
                    {"processed": 1, "written": 1, "lint_failed": [], "skipped": 0}
                ),
                stderr="",
            )
        return subprocess.CompletedProcess(cmd, 0, stdout="{}", stderr="")

    args = drv.arguments(
        [
            "run",
            "--pane",
            "w4:p1",
            "--agent",
            "adv-x",
            "--batch",
            "2",
            "--max-batches",
            "3",
            "--root",
            str(tmp_path),
            "--submit-delay",
            "0",
            "--idle-required",
            "0",
            "--wait-timeout",
            "0.05",
            "--poll-seconds",
            "0.01",
        ]
    )
    rc = drv.ReportAdvisorDriver(args, runner=_happy_runner).run()
    assert rc == 0

    # Verify alt+m submit, release of missing 102, and apply of valid 101
    cmds = [c for c, _ in calls]
    assert ["herdr", "pane", "send-keys", "w4:p1", "alt+m"] in cmds
    assert any(c[-2:] == ["--release", "102"] for c in cmds)
    apply_calls = [(c, inp) for c, inp in calls if "--apply-responses" in c]
    assert len(apply_calls) == 1
    sent = json.loads(apply_calls[0][1] or "[]")
    assert len(sent) == 1
    assert sent[0]["cycle_id"] == 101
    assert sent[0]["task_id"] == "rep-101"
    assert sent[0]["model"] == "gemini (adv-x agy)"

    # Blocked advisor > blocked_limit aborts (rc=2) and releases active claims
    blocked_calls: list[list[str]] = []

    def _blocked_runner(cmd: list[str], inp: str | None = None):
        blocked_calls.append(list(cmd))
        if "--export" in cmd:
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps(
                    [
                        {
                            "cycle_id": 201,
                            "symbol": "A-USDT-SWAP",
                            "task_id": "rep-201",
                            "prompt_version": "v1",
                            "system_prompt": "s",
                            "user_prompt": "u",
                            "json_schema": {},
                        }
                    ]
                ),
                stderr="",
            )
        if cmd[:3] == ["herdr", "agent", "get"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout='{"agent_status":"blocked"}', stderr=""
            )
        return subprocess.CompletedProcess(cmd, 0, stdout="{}", stderr="")

    args_blocked = drv.arguments(
        [
            "run",
            "--pane",
            "w4:p1",
            "--agent",
            "adv-x",
            "--batch",
            "1",
            "--max-batches",
            "1",
            "--root",
            str(tmp_path / "b2"),
            "--submit-delay",
            "0",
            "--blocked-limit",
            "0.01",
            "--wait-timeout",
            "2.0",
            "--poll-seconds",
            "0.02",
        ]
    )
    rc_blocked = drv.ReportAdvisorDriver(args_blocked, runner=_blocked_runner).run()
    assert rc_blocked == 2
    assert any(c[-2:] == ["--release", "201"] for c in blocked_calls)


def test_driver_cycle_ids_loops_across_multiple_batches(tmp_path):
    drv = _load_driver()
    remaining = [101, 102, 103, 104]
    applied_all: list[int] = []

    def _runner(cmd: list[str], inp: str | None = None):
        if "--export" in cmd:
            assert "--cycle-ids" in cmd
            assert cmd[cmd.index("--cycle-ids") + 1] == "101,102,103,104"
            batch_ids = remaining[:2]
            del remaining[:2]
            tasks = [
                {
                    "cycle_id": cid,
                    "symbol": f"S{cid}-USDT-SWAP",
                    "task_id": f"tok-{cid}",
                    "prompt_version": "v1",
                    "system_prompt": "s",
                    "user_prompt": "u",
                    "json_schema": {"type": "object", "required": ["one_liner"]},
                }
                for cid in batch_ids
            ]
            return subprocess.CompletedProcess(
                cmd, 0, stdout=json.dumps(tasks), stderr=""
            )
        if cmd[:3] == ["herdr", "agent", "prompt"]:
            out_dir = tmp_path / "out"
            out_dir.mkdir(parents=True, exist_ok=True)
            for cid in (101, 102, 103, 104):
                p = out_dir / f"{cid}.json"
                p.write_text(f'{{"one_liner":"ok {cid}"}}', encoding="utf-8")
                fut = os.path.getmtime(p) + 5.0
                os.utime(p, (fut, fut))
            return subprocess.CompletedProcess(cmd, 0, stdout="ok", stderr="")
        if cmd[:3] == ["herdr", "agent", "get"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout='{"agent_status":"idle"}', stderr=""
            )
        if "--apply-responses" in cmd:
            items = json.loads(inp or "[]")
            applied_all.extend(item["cycle_id"] for item in items)
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps(
                    {
                        "processed": len(items),
                        "written": len(items),
                        "lint_failed": [],
                        "skipped": 0,
                    }
                ),
                stderr="",
            )
        return subprocess.CompletedProcess(cmd, 0, stdout="{}", stderr="")

    args = drv.arguments(
        [
            "run",
            "--pane",
            "w4:p1",
            "--agent",
            "adv-x",
            "--batch",
            "2",
            "--max-batches",
            "5",
            "--cycle-ids",
            "101,102,103,104",
            "--root",
            str(tmp_path),
            "--submit-delay",
            "0",
            "--idle-required",
            "0",
            "--wait-timeout",
            "1.0",
            "--poll-seconds",
            "0.01",
        ]
    )
    rc = drv.ReportAdvisorDriver(args, runner=_runner).run()
    assert rc == 0
    assert applied_all == [101, 102, 103, 104]


def test_parse_id_list_and_invalid_cli_args():
    drv = _load_driver()
    assert drv.parse_id_list(" 5, 2, 5 9 ") == [5, 2, 9]
    with pytest.raises(SystemExit):
        drv.arguments(
            [
                "run",
                "--pane",
                "w4:p1",
                "--agent",
                "adv",
                "--batch",
                "0",
                "--root",
                "/tmp/x",
            ]
        )
