#!/usr/bin/env python3
"""Host-side stdlib helper: run `claude -p` in parallel for OKX v3 cycle review.

Reads exported tasks from stdin (JSON array or JSONL from
`python -m backend.library.okx_review --export N`) and prints a JSON array to
stdout for `--apply-responses -`. Diagnostic logs go strictly to stderr.

Exits with code 75 (EX_TEMPFAIL) when a Claude subscription usage/rate limit is
hit so the shell loop backs off for 30 minutes while still applying any
already-completed verdicts.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import shutil
import sys
from datetime import datetime, timezone
from typing import Any

EXIT_RATE_LIMITED = 75
DEFAULT_MODEL = "claude-opus-5-5"
DEFAULT_CLAUDE_BIN = "/root/.nvm/versions/node/v26.13.0/bin/claude"
MODEL_LABEL_SUFFIX = " (claude-code)"
DEFAULT_PARALLEL = 2
MAX_PARALLEL = 4
DEFAULT_TIMEOUT = 600.0

DISALLOWED_TOOLS = (
    "Bash,Read,Edit,Write,MultiEdit,Glob,Grep,WebFetch,WebSearch,"
    "NotebookEdit,Task,Agent,TodoWrite,Skill"
)
EMPTY_MCP_CONFIG = '{"mcpServers":{}}'

VERDICT_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["verdict", "error", "start", "top", "end", "reason"],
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

_LIMIT_PATTERNS = (
    "usage limit",
    "rate limit",
    "hit your limit",
    "5-hour limit",
    "weekly limit",
    "out of extra usage",
    "quota exceeded",
    "too many requests",
    "overloaded",
    "http 429",
    "status 429",
    "error 429",
    "code 429",
)
_LIMIT_REGEXES = (re.compile(r"hit your\b.{0,40}\blimit", re.IGNORECASE),)
_CODE_FENCE_RE = re.compile(r"^```(?:json)?\s*|\s*```$", re.IGNORECASE)


def _log(message: str) -> None:
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    sys.stderr.write(f"{stamp} [okx_cycle_review_helper] {message}\n")
    sys.stderr.flush()


def is_subscription_limit(text: str) -> bool:
    """True when error text reflects Claude subscription quota/rate exhaustion."""
    low = (text or "").lower()
    if any(pat in low for pat in _LIMIT_PATTERNS):
        return True
    if "resets " in low and "limit" in low:
        return True
    return any(rx.search(text or "") is not None for rx in _LIMIT_REGEXES)


def extract_json_object(
    stdout_text: str,
    *,
    direct_keys: tuple[str, ...] = ("verdict", "error"),
) -> tuple[dict[str, Any] | None, str | None, bool, bool]:
    """Parse `claude -p --output-format json --json-schema ...` output.

    Returns (payload_dict, error_message, envelope_is_error, is_valid_json_envelope).
    """
    raw = stdout_text.strip()
    if not raw:
        return None, "empty claude output", False, False
    try:
        envelope = json.loads(raw)
    except json.JSONDecodeError as exc:
        return None, f"non-json claude output: {exc}", False, False

    if not isinstance(envelope, dict):
        return None, "unexpected non-object json output", False, False

    if envelope.get("is_error"):
        err_text = str(envelope.get("result") or envelope.get("error") or "is_error")
        return None, err_text, True, True

    structured = envelope.get("structured_output")
    if isinstance(structured, dict):
        return structured, None, False, True

    if direct_keys and all(key in envelope for key in direct_keys):
        return envelope, None, False, True

    result_val = envelope.get("result")
    if isinstance(result_val, dict):
        return result_val, None, False, True
    if isinstance(result_val, str) and result_val.strip():
        cleaned = _CODE_FENCE_RE.sub("", result_val.strip()).strip()
        try:
            parsed = json.loads(cleaned)
        except json.JSONDecodeError as exc:
            return None, f"result field is not valid json: {exc}", False, True
        if isinstance(parsed, dict):
            return parsed, None, False, True
    return None, "missing structured_output/result in claude envelope", False, True


def extract_verdict_object(
    stdout_text: str,
) -> tuple[dict[str, Any] | None, str | None, bool, bool]:
    """Parse verdict JSON object from `claude -p` output."""
    return extract_json_object(stdout_text, direct_keys=("verdict", "error"))


def default_claude_bin() -> str:
    """Resolve `claude` on PATH with US host NVM install fallback."""
    return shutil.which("claude") or DEFAULT_CLAUDE_BIN


def build_claude_command(
    *,
    claude_bin: str,
    model: str,
    system_prompt: str,
    json_schema: dict[str, Any] | None = None,
) -> list[str]:
    """Build non-interactive, tool-disabled `claude -p` CLI arguments."""
    schema = VERDICT_JSON_SCHEMA if json_schema is None else json_schema
    return [
        claude_bin,
        "-p",
        "--model",
        model,
        "--output-format",
        "json",
        "--json-schema",
        json.dumps(schema, separators=(",", ":"), ensure_ascii=False),
        "--system-prompt",
        system_prompt,
        "--tools",
        "",
        "--disallowedTools",
        DISALLOWED_TOOLS,
        "--strict-mcp-config",
        "--mcp-config",
        EMPTY_MCP_CONFIG,
        "--permission-mode",
        "dontAsk",
        "--no-session-persistence",
    ]


def _subprocess_env() -> dict[str, str]:
    env = dict(os.environ)
    if not env.get("ANTHROPIC_API_KEY"):
        env.pop("ANTHROPIC_API_KEY", None)
    return env


def parse_input_items(raw_text: str) -> list[dict[str, Any]]:
    """Parse exported tasks from either a JSON array or newline-delimited JSONL."""
    text = raw_text.strip()
    if not text:
        return []
    if text.startswith("["):
        data = json.loads(text)
        if not isinstance(data, list):
            raise ValueError("input JSON must be an array of task objects")
        return [item for item in data if isinstance(item, dict)]
    items: list[dict[str, Any]] = []
    for line in text.splitlines():
        line = line.strip()
        if line:
            obj = json.loads(line)
            if isinstance(obj, dict):
                items.append(obj)
    return items


async def run_one(
    item: dict[str, Any],
    *,
    claude_bin: str,
    model: str,
    timeout: float,
    limit_hit: asyncio.Event,
) -> tuple[dict[str, Any] | None, bool]:
    """Run one `claude -p` verdict call. Returns ``(response_item, hit_limit)``."""
    cycle_id = item.get("cycle_id")
    symbol = item.get("symbol", "")
    attempt = item.get("attempt", 1)
    stage = item.get("stage", "initial")
    prompt_version = item.get("prompt_version") or "okx-cycle-review-v1"
    model_label = f"{model}{MODEL_LABEL_SUFFIX}"

    if limit_hit.is_set():
        return (
            {
                "cycle_id": cycle_id,
                "model": model_label,
                "prompt_version": prompt_version,
                "tempfail": True,
                "rate_limited": True,
                "error": "skipped after peer hit subscription limit",
            },
            True,
        )

    cmd = build_claude_command(
        claude_bin=claude_bin,
        model=model,
        system_prompt=str(item.get("system_prompt") or ""),
    )
    user_prompt = str(item.get("user_prompt") or "")

    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd="/tmp",
            env=_subprocess_env(),
        )
    except OSError as exc:
        _log(f"spawn_failed cycle_id={cycle_id} symbol={symbol} err={exc}")
        return (
            {
                "cycle_id": cycle_id,
                "model": model_label,
                "prompt_version": prompt_version,
                "tempfail": True,
                "error": f"spawn_failed: {exc}",
            },
            False,
        )

    try:
        stdout_b, stderr_b = await asyncio.wait_for(
            proc.communicate(user_prompt.encode("utf-8")),
            timeout=timeout,
        )
    except asyncio.TimeoutError:
        try:
            proc.kill()
            await proc.wait()
        except ProcessLookupError:
            pass
        _log(f"timeout cycle_id={cycle_id} symbol={symbol} timeout={timeout:.0f}s")
        return (
            {
                "cycle_id": cycle_id,
                "model": model_label,
                "prompt_version": prompt_version,
                "tempfail": True,
                "error": f"timeout: claude timed out after {timeout:.0f}s",
            },
            False,
        )

    stdout_text = stdout_b.decode("utf-8", errors="replace")
    stderr_text = stderr_b.decode("utf-8", errors="replace")

    verdict_obj, err, env_is_error, is_json_envelope = extract_verdict_object(
        stdout_text
    )
    if proc.returncode == 0 and verdict_obj is not None:
        _log(
            f"ok cycle_id={cycle_id} symbol={symbol} attempt={attempt} "
            f"stage={stage} verdict={verdict_obj.get('verdict')}"
        )
        return (
            {
                "cycle_id": cycle_id,
                "model": model_label,
                "prompt_version": prompt_version,
                "reviewed_at": datetime.now(timezone.utc).isoformat(),
                "response": verdict_obj,
            },
            False,
        )

    # Scan ONLY stderr, is_error payloads, or non-JSON stdout for limit phrases
    # so normal JSON verdicts mentioning price/429 numbers never false-trigger.
    limit_sources: list[str] = []
    if stderr_text.strip():
        limit_sources.append(stderr_text)
    if env_is_error and err:
        limit_sources.append(err)
    if not is_json_envelope and stdout_text.strip():
        limit_sources.append(stdout_text)

    if any(is_subscription_limit(src) for src in limit_sources):
        limit_hit.set()
        snippet = (err or stderr_text or stdout_text).strip().replace("\n", " ")[:200]
        _log(f"subscription_limit cycle_id={cycle_id} symbol={symbol} detail={snippet}")
        return (
            {
                "cycle_id": cycle_id,
                "model": model_label,
                "prompt_version": prompt_version,
                "tempfail": True,
                "rate_limited": True,
                "error": f"rate_limit: {snippet}",
            },
            True,
        )

    detail = (
        err
        or stderr_text.strip().replace("\n", " ")[:200]
        or f"cli_rc_{proc.returncode}: claude exited with code {proc.returncode}"
    )
    is_transient = proc.returncode != 0
    if is_transient and not detail.startswith("cli_rc_"):
        detail = f"cli_rc_{proc.returncode}: {detail}"
    _log(
        f"failed cycle_id={cycle_id} symbol={symbol} rc={proc.returncode} "
        f"detail={detail}"
    )
    return (
        {
            "cycle_id": cycle_id,
            "model": model_label,
            "prompt_version": prompt_version,
            "tempfail": is_transient,
            "error": detail,
        },
        False,
    )


async def process_batch(
    items: list[dict[str, Any]],
    *,
    claude_bin: str | None = None,
    model: str = DEFAULT_MODEL,
    parallel: int = DEFAULT_PARALLEL,
    timeout: float = DEFAULT_TIMEOUT,
) -> tuple[list[dict[str, Any]], bool]:
    resolved_bin = claude_bin or default_claude_bin()
    sem = asyncio.Semaphore(max(1, min(int(parallel), MAX_PARALLEL)))
    limit_hit = asyncio.Event()

    async def _guarded(item: dict[str, Any]) -> tuple[dict[str, Any] | None, bool]:
        async with sem:
            return await run_one(
                item,
                claude_bin=resolved_bin,
                model=model,
                timeout=timeout,
                limit_hit=limit_hit,
            )

    results = await asyncio.gather(*(_guarded(item) for item in items))
    outputs: list[dict[str, Any]] = []
    any_limit = False
    for out, hit in results:
        if hit:
            any_limit = True
        if out is not None:
            outputs.append(out)
    return outputs, any_limit


def arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--parallel",
        type=int,
        default=DEFAULT_PARALLEL,
        help=(
            f"max parallel claude -p calls "
            f"(1..{MAX_PARALLEL}, default {DEFAULT_PARALLEL})"
        ),
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT,
        help=f"per-call timeout in seconds (default {DEFAULT_TIMEOUT:.0f})",
    )
    parser.add_argument(
        "--model",
        default=DEFAULT_MODEL,
        help=f"Claude model name (default {DEFAULT_MODEL})",
    )
    parser.add_argument(
        "--claude-bin",
        default=default_claude_bin(),
        help="path to claude CLI binary (defaults to PATH or US NVM fallback)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = arguments(argv)
    items = parse_input_items(sys.stdin.read())
    if not items:
        sys.stdout.write("[]\n")
        sys.stdout.flush()
        return 0
    outputs, any_limit = asyncio.run(
        process_batch(
            items,
            claude_bin=args.claude_bin,
            model=args.model,
            parallel=args.parallel,
            timeout=args.timeout,
        )
    )
    sys.stdout.write(json.dumps(outputs, ensure_ascii=False) + "\n")
    sys.stdout.flush()
    return EXIT_RATE_LIMITED if any_limit else 0


if __name__ == "__main__":
    raise SystemExit(main())
