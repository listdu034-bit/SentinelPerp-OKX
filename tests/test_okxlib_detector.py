"""Unit and TimescaleDB integration tests for OKX v3 cycle library (okxlib.*)."""

from __future__ import annotations

import json
import os
from contextlib import asynccontextmanager
from dataclasses import fields
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest

from backend.config.settings import Settings
from backend.features import runtime as runtime_mod
from backend.features.hourly import HOUR
from backend.library import cycles as public_cycles
from backend.library import okx_v3
from backend.library.cycle_detector import BRIEF_CRASH_MAX_HOURS, DAY, Cycle, detect
from backend.library.wicks import (
    WICK_BODY_RATIO,
    eff_high,
    eff_low,
    is_lower_wick,
    is_upper_wick,
    row_eff_high,
    row_eff_low,
    row_is_lower_wick,
    row_is_upper_wick,
)

UTC = timezone.utc
T0 = datetime(2026, 12, 4, 0, 0, tzinfo=UTC)
SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


def _bar(
    offset_hours: int,
    close: float,
    *,
    open_: float | None = None,
    high: float | None = None,
    low: float | None = None,
    base: datetime = T0,
) -> dict:
    o = close if open_ is None else open_
    h = max(o, close) if high is None else high
    lo = min(o, close) if low is None else low
    return {
        "hour": base + offset_hours * HOUR,
        "open": o,
        "high": h,
        "low": lo,
        "close": close,
        "volume_usd": 1_000_000.0,
    }


# ---------------------------------------------------------------------------
# Pure unit tests — frozen wicks.py contract, detector rules, helpers, runtime
# ---------------------------------------------------------------------------


def test_wicks_frozen_contract_and_null_open_fallback():
    assert WICK_BODY_RATIO == 1.05

    # Exact 1.05 boundary is NOT a wick (strict >)
    assert is_lower_wick(1.05, 1.00, 1.05) is False
    assert is_lower_wick(1.051, 1.00, 1.06) is True
    assert eff_low(1.05, 1.00, 1.05) == pytest.approx(1.00)
    assert eff_low(1.051, 1.00, 1.08) == pytest.approx(1.051)

    assert is_upper_wick(1.00, 1.05, 1.00) is False
    assert is_upper_wick(0.98, 1.051, 1.00) is True
    assert eff_high(1.00, 1.05, 1.00) == pytest.approx(1.05)
    assert eff_high(0.98, 1.051, 1.00) == pytest.approx(1.00)

    # Real directional candles are NOT wicks
    assert is_lower_wick(1.00, 0.78, 0.80) is False
    assert is_upper_wick(0.80, 1.02, 1.00) is False

    # NULL open falls back to close without crashing or false-firing
    assert is_lower_wick(None, 0.96, 1.00) is False
    assert is_lower_wick(None, 0.90, 1.00) is True
    assert eff_low(None, 0.90, 1.00) == pytest.approx(1.00)
    assert is_upper_wick(None, 1.04, 1.00) is False
    assert is_upper_wick(None, 1.10, 1.00) is True
    assert eff_high(None, 1.10, 1.00) == pytest.approx(1.00)

    no_open_row = {"hour": T0, "open": None, "high": 1.20, "low": 0.80, "close": 1.00}
    assert row_is_lower_wick(no_open_row) is True
    assert row_is_upper_wick(no_open_row) is True
    assert row_eff_low(no_open_row) == pytest.approx(1.00)
    assert row_eff_high(no_open_row) == pytest.approx(1.00)


def test_public_cycle_fields_and_default_detect_unchanged():
    """Public cycles.py column schema and default detect() stay byte-for-byte intact."""
    field_names = tuple(f.name for f in fields(Cycle))
    assert "below_count" not in field_names
    assert "below_count" not in public_cycles.FIELDS

    bars = [
        *(_bar(h, 1.00, open_=1.00, high=1.01, low=0.99) for h in range(23)),
        _bar(23, 0.98, open_=0.99, high=1.00, low=0.70),  # lower wick
        _bar(24, 1.00, open_=0.98, high=1.01, low=0.98),
        _bar(25, 1.30, open_=1.02, high=1.90, low=1.02),  # upper wick
        _bar(26, 0.65, open_=0.90, high=0.95, low=0.60),  # immediate round_trip
    ]
    [cyc] = list(detect("OKX-PUBLIC-USDT-SWAP", bars))
    assert cyc.start_at == T0 + 23 * HOUR
    assert cyc.start_price == pytest.approx(0.70)
    assert cyc.extreme_at == T0 + 25 * HOUR
    assert cyc.extreme_price == pytest.approx(1.90)
    assert cyc.end_at == T0 + 26 * HOUR
    assert cyc.end_reason == "round_trip"


def test_tokyo_rules_no_base_trigger_rt_tail_48h_and_brief_crash_split():
    """okx_v3 disables 30d base trigger, uses 48h rt_tail, merges <=6h, splits >6h."""
    # 1) Slow grind +38% over ~95h after 610h base (max 24h gain +9.6% < 20%):
    #    default detect (use_base_trigger=True) triggers via base30; okx_v3 does NOT.
    slow_bars = [_bar(h, 1.00) for h in range(610)]
    for k in range(1, 95):
        px = 1.00 + k * 0.004
        slow_bars.append(_bar(610 + k, px, open_=px, high=px, low=px))
    assert len(list(detect("SLOW-USDT-SWAP", slow_bars))) >= 1
    assert list(okx_v3.detect_okx_v3("SLOW-USDT-SWAP", slow_bars)) == []

    # 2) Dump-tail 48h absorbs immediate crash bounce into 1 cycle (EDEN/INIT-like)
    dump_bars = [
        *(_bar(h, 1.00) for h in range(25)),
        _bar(25, 1.30, open_=1.05, high=1.35, low=1.05),
        _bar(30, 1.80, open_=1.60, high=1.82, low=1.58),
        _bar(35, 0.90, open_=1.10, high=1.12, low=0.88),  # close <= start
        _bar(40, 1.35, open_=1.00, high=1.38, low=0.98),  # sub-top bounce (absorbed)
        _bar(45, 0.80, open_=0.95, high=0.96, low=0.78),  # fresh low at h=45
        *(_bar(h, 0.85, open_=0.85, high=0.87, low=0.82) for h in range(46, 95)),
    ]
    [absorbed] = list(okx_v3.detect_okx_v3("EDEN-USDT-SWAP", dump_bars))
    assert absorbed.status == "complete"
    assert absorbed.end_reason == "round_trip"
    assert absorbed.end_at == T0 + 45 * HOUR
    assert absorbed.low_price == pytest.approx(0.78)

    # 3) Brief crash <= 6h merges on new high; 7h crash splits on new high
    def _crash_split(below_h: int) -> list[dict]:
        out = [
            *(_bar(h, 1.00) for h in range(25)),
            _bar(25, 1.30, open_=1.05, high=1.35, low=1.05),
            _bar(30, 1.75, open_=1.55, high=1.80, low=1.55),
        ]
        for k in range(below_h):
            out.append(_bar(35 + k, 0.92, open_=0.93, high=0.95, low=0.90))
        out.append(_bar(35 + below_h + 3, 2.05, open_=1.80, high=2.10, low=1.78))
        return out

    merged = list(
        okx_v3.detect_okx_v3("AKE-USDT-SWAP", _crash_split(BRIEF_CRASH_MAX_HOURS))
    )
    assert len(merged) == 1
    assert merged[0].status == "open"
    assert merged[0].extreme_price == pytest.approx(2.10)

    split = list(
        okx_v3.detect_okx_v3("ZETA-USDT-SWAP", _crash_split(BRIEF_CRASH_MAX_HOURS + 1))
    )
    assert len(split) == 2
    assert split[0].status == "complete"
    assert split[0].end_reason == "round_trip"
    assert split[1].status == "open"
    assert split[1].extreme_price == pytest.approx(2.10)


def test_wick_safe_start_top_and_low_with_okx_v3():
    """Wick start snapped, upper-wick top ignored, single lower wick does not close."""
    # 1) 12-04 crash wick start snapped to nearest non-wick bar within +-2h
    crash_bars = [_bar(h, 0.106, open_=0.106, high=0.108, low=0.105) for h in range(23)]
    crash_bars.append(_bar(23, 0.100, open_=0.103, high=0.104, low=0.055))  # wick
    crash_bars.append(_bar(24, 0.104, open_=0.101, high=0.106, low=0.101))  # ok
    crash_bars.append(_bar(25, 0.125, open_=0.104, high=0.128, low=0.104))  # trigger
    crash_bars.append(_bar(35, 0.450, open_=0.400, high=0.455, low=0.395))  # real top
    crash_bars.append(_bar(36, 0.440, open_=0.445, high=0.620, low=0.430))  # upper wick
    crash_bars.append(_bar(38, 0.360, open_=0.370, high=0.380, low=0.180))  # lower wick
    for h in range(39, 118):
        crash_bars.append(_bar(h, 0.350, open_=0.350, high=0.365, low=0.335))

    [mid] = list(okx_v3.detect_okx_v3("BTW-USDT-SWAP", crash_bars))
    assert mid.start_at == T0 + 24 * HOUR
    assert mid.start_price == pytest.approx(0.101)
    assert mid.extreme_at == T0 + 35 * HOUR
    assert mid.extreme_price == pytest.approx(0.455)
    assert mid.status == "open"
    assert mid.end_at is None
    assert mid.low_price == pytest.approx(0.335)

    # Real non-wick fall below halfway ((0.101 + 0.455)/2 = 0.278) + 72h closes cleanly
    crash_bars.append(_bar(120, 0.245, open_=0.310, high=0.315, low=0.240))
    for h in range(121, 195):
        crash_bars.append(_bar(h, 0.270, open_=0.268, high=0.275, low=0.260))
    [done] = list(okx_v3.detect_okx_v3("BTW-USDT-SWAP", crash_bars))
    assert done.status == "complete"
    assert done.end_reason == "settled"
    assert done.end_at == T0 + 120 * HOUR
    assert done.low_price == pytest.approx(0.240)

    # 2) Flat coin with a single crash wick does not trigger a fake cycle
    flat_wick = [
        *(_bar(h, 1.00) for h in range(23)),
        _bar(23, 0.98, open_=0.99, high=1.00, low=0.60),
        *(_bar(h, 0.99) for h in range(24, 40)),
    ]
    assert list(okx_v3.detect_okx_v3("FLAT-USDT-SWAP", flat_wick)) == []


def test_case_window_7d_and_rebound_gate_7d_rule8():
    earliest = datetime(2026, 11, 5, 7, 0, tzinfo=UTC)
    s0 = datetime(2026, 11, 10, 0, 0, tzinfo=UTC)

    # 3d cycle -> padded symmetrically (+2d before, +2d after = 7d)
    ws, we = okx_v3.case_window(s0, s0 + 3 * DAY, earliest=earliest)
    assert ws == s0 - 2 * DAY
    assert we == s0 + 5 * DAY
    assert we - ws == okx_v3.CASE_MIN_WINDOW

    # Pre-history shortfall shifted to pad_after
    near_start = earliest + 12 * HOUR
    ws2, we2 = okx_v3.case_window(near_start, near_start + 24 * HOUR, earliest=earliest)
    assert ws2 == earliest
    assert we2 == earliest + okx_v3.CASE_MIN_WINDOW

    # >= 7d cycle unpadded
    assert okx_v3.case_window(s0, s0 + 9 * DAY, earliest=earliest) == (s0, s0 + 9 * DAY)

    # Rule 8: <72 prior bars -> exempt (None, None)
    short_hist = [_bar(h, 2.0, base=s0) for h in range(-48, 0)] + [
        _bar(0, 1.0, base=s0),
        _bar(5, 1.5, base=s0),
    ]
    assert okx_v3.compute_rebound_gate(
        s0, s0 + 5 * HOUR, short_hist, recompute_prior=True
    ) == (None, None)
    assert (
        okx_v3.is_rebound_gated_out({"prior_high_close": None, "breakout_at": None})
        is False
    )

    # >=72 prior bars: bounce below prior 7d high is gated out; breakout clears gate
    prior = [_bar(h, 1.8 if h == -40 else 1.2, base=s0) for h in range(-168, 0)]
    bounce_rise = [_bar(0, 1.0, base=s0), _bar(4, 1.6, base=s0), _bar(8, 1.75, base=s0)]
    hi, brk = okx_v3.compute_rebound_gate(
        s0, s0 + 8 * HOUR, [*prior, *bounce_rise], recompute_prior=True
    )
    assert hi == pytest.approx(1.8)
    assert brk is None
    assert okx_v3.is_rebound_gated_out({"prior_high_close": hi, "breakout_at": brk})

    breakout_rise = [*bounce_rise, _bar(10, 1.85, base=s0), _bar(12, 2.20, base=s0)]
    hi2, brk2 = okx_v3.compute_rebound_gate(
        s0, s0 + 12 * HOUR, [*prior, *breakout_rise], recompute_prior=True
    )
    assert hi2 == pytest.approx(1.8)
    assert brk2 == s0 + 10 * HOUR
    assert (
        okx_v3.is_rebound_gated_out({"prior_high_close": hi2, "breakout_at": brk2})
        is False
    )


async def test_okx_v3_cli_and_dry_run_readonly(monkeypatch):
    args_default = okx_v3.arguments([])
    assert args_default.apply is False
    assert args_default.symbol_list is None

    args_dry = okx_v3.arguments(
        ["--dry-run", "--symbols", "EDEN-USDT-SWAP, BTW-USDT-SWAP, EDEN-USDT-SWAP"]
    )
    assert args_dry.apply is False
    assert args_dry.symbol_list == ["EDEN-USDT-SWAP", "BTW-USDT-SWAP"]

    args_apply = okx_v3.arguments(["--apply", "--start", "2026-11-05T07:00:00Z"])
    assert args_apply.apply is True
    assert args_apply.start_dt == datetime(2026, 11, 5, 7, 0, tzinfo=UTC)

    with pytest.raises(SystemExit):
        okx_v3.arguments(["--dry-run", "--apply"])
    with pytest.raises(SystemExit):
        okx_v3.arguments(["--symbols", " , "])

    # Dry-run runs strictly readonly and emits per-symbol stored vs new cycles
    bars = [
        *(_bar(h, 1.00) for h in range(25)),
        _bar(25, 1.30, open_=1.05, high=1.35, low=1.05),
        _bar(30, 1.90, open_=1.70, high=1.92, low=1.68),
    ]
    [detected_cycle] = list(okx_v3.detect_okx_v3("BICO-USDT-SWAP", bars))

    async def fake_history(db, end, *, start=None, symbols=None):
        assert symbols == ["BICO-USDT-SWAP"]
        yield detected_cycle

    monkeypatch.setattr(okx_v3, "history", fake_history)
    tx_log: list[tuple[str | None, bool]] = []

    @asynccontextmanager
    async def transaction(*, isolation=None, readonly=False):
        tx_log.append((isolation, readonly))
        yield

    async def fetch(sql, *args):
        assert "okxlib." in sql or "public." in sql
        return []

    async def fetchval(sql, *args):
        return False

    async def execute(sql, *args):
        raise AssertionError(f"dry-run must never write: {sql}")

    fake_db = SimpleNamespace(
        transaction=transaction, fetch=fetch, fetchval=fetchval, execute=execute
    )
    report = await okx_v3.backfill_okxlib(
        fake_db, T0 + 40 * HOUR, apply=False, symbols=["BICO-USDT-SWAP"]
    )
    assert tx_log == [("repeatable_read", True)]
    assert report["mode"] == "dry-run"
    assert report["totals"]["symbols_checked"] == 1
    assert report["totals"]["changed_symbols"] == 1
    assert report["totals"]["inserted"] == 1
    [entry] = report["per_symbol"]
    assert entry["symbol"] == "BICO-USDT-SWAP"
    assert entry["stored"] == []
    assert len(entry["new"]) == 1
    assert entry["new"][0]["status"] == "open"
    assert entry["new"][0]["rise_pct"] == pytest.approx(92.0)


async def test_runtime_okxlib_gate_default_off_and_enabled_lock(monkeypatch):
    """M2Runtime schedules okxlib_cycles only when Settings/OKXLIB_ENABLED is truthy."""
    monkeypatch.delenv("OKXLIB_ENABLED", raising=False)
    assert Settings(_env_file=None).okxlib_enabled is False
    assert (
        runtime_mod._okxlib_enabled(Settings(_env_file=None, okxlib_enabled=True))
        is True
    )
    assert (
        runtime_mod._okxlib_enabled(Settings(_env_file=None, okxlib_enabled=False))
        is False
    )

    def _make_runtime(okxlib_flag=None):
        rt = object.__new__(runtime_mod.M2Runtime)
        rt.stopping = False
        rt.running = set()
        rt.settings = SimpleNamespace(
            m2_scheduler_enabled=True,
            **({"okxlib_enabled": okxlib_flag} if okxlib_flag is not None else {}),
        )
        rt.analysis = SimpleNamespace(start=lambda: None)
        rt.explanations = SimpleNamespace(start=lambda: None)
        added = []
        rt.scheduler = SimpleNamespace(
            add_job=lambda *a, **kw: added.append((a, kw)),
            start=lambda: None,
        )
        return rt, added

    # 1) Default OFF: not scheduled, tick is a no-op without touching pool
    rt_off, added_off = _make_runtime()
    rt_off.pool = None
    rt_off.start()
    job_ids_off = {kw["id"] for _, kw in added_off}
    assert "okxlib_cycles" not in job_ids_off
    assert "cycle_library" in job_ids_off
    await rt_off.okxlib_cycles_tick()  # no-op, does not touch rt_off.pool

    # 2) Enabled via env var OKXLIB_ENABLED=true: scheduled at :18 & uses OKXLIB_LOCK
    monkeypatch.setenv("OKXLIB_ENABLED", "true")
    rt_on, added_on = _make_runtime()
    rt_on.start()
    okx_jobs = [kw for _, kw in added_on if kw["id"] == "okxlib_cycles"]
    assert len(okx_jobs) == 1
    assert okx_jobs[0]["minute"] == 18

    locks_taken: list[int] = []
    called_hourly: list[bool] = []

    class FakeConn:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def fetchval(self, sql, *args):
            if "pg_try_advisory_xact_lock" in sql:
                locks_taken.append(args[0])
                return True
            return None

    class FakePool:
        @asynccontextmanager
        async def acquire(self):
            yield FakeConn()

    async def fake_run_hourly(db, now):
        called_hourly.append(True)
        return {"symbols": 1, "cycles": 1, "updated": 1, "seconds": 0.01}

    monkeypatch.setattr(runtime_mod, "run_okxlib_hourly", fake_run_hourly)
    rt_on.pool = FakePool()
    await rt_on.okxlib_cycles_tick()
    assert locks_taken == [okx_v3.OKXLIB_LOCK]
    assert okx_v3.OKXLIB_LOCK == 420240
    assert called_hourly == [True]


async def test_okx_v3_statement_timeout_in_hourly_and_cli_main(monkeypatch):
    """A-P1-1: both run_okxlib_hourly and CLI main enforce a 30s statement_timeout."""
    executed_sql: list[str] = []

    class FakeHourlyDB:
        async def execute(self, sql, *args):
            executed_sql.append(sql)

        async def fetch(self, sql, *args):
            return []

    summary = await okx_v3.run_okxlib_hourly(FakeHourlyDB(), T0 + 10 * HOUR)
    assert summary["symbols"] == 0
    assert executed_sql[0] == "SET LOCAL statement_timeout = '30s'"

    connect_calls: list[dict] = []

    class FakeConn:
        async def close(self):
            return None

    async def fake_connect(dsn, *, server_settings=None):
        connect_calls.append({"dsn": dsn, "server_settings": server_settings})
        return FakeConn()

    async def fake_backfill(db, now, *, apply=False, start=None, symbols=None):
        return {"mode": "dry-run", "totals": {"symbols_checked": 0}}

    monkeypatch.setenv("DATABASE_URL", "postgresql://test/db")
    monkeypatch.setattr(okx_v3.asyncpg, "connect", fake_connect)
    monkeypatch.setattr(okx_v3, "backfill_okxlib", fake_backfill)
    await okx_v3.main(["--dry-run"])
    assert connect_calls == [
        {
            "dsn": "postgresql://test/db",
            "server_settings": {
                "application_name": "okxlib_v3",
                "statement_timeout": "30000",
            },
        }
    ]


# ---------------------------------------------------------------------------
# Disposable TimescaleDB integration tests — schema round-trip & isolation
# ---------------------------------------------------------------------------


async def _write_public_hourly(conn, symbol: str, bars: list[dict]):
    await conn.executemany(
        "INSERT INTO public.feature_hourly "
        "(symbol, hour, open, high, low, close, volume_usd, oi_usd, "
        "long_liq_usd, short_liq_usd, minutes, final_minutes, trade_minutes, "
        "oi_minutes, funding_minutes, basis_minutes, obi_minutes) "
        "VALUES ($1, $2, $3, $4, $5, $6, 1000000, 5000000, "
        "0, 0, 60, 60, 0, 60, 0, 0, 0) "
        "ON CONFLICT (symbol, hour) DO UPDATE SET open=EXCLUDED.open, "
        "high=EXCLUDED.high, low=EXCLUDED.low, close=EXCLUDED.close",
        [
            (symbol, b["hour"], b["open"], b["high"], b["low"], b["close"])
            for b in bars
        ],
    )


@pytest.fixture
async def okxlib_db():
    dsn = os.getenv("TEST_M2_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires dedicated M2 test database")
    conn = await asyncpg.connect(dsn)
    symbols: list[str] = []
    try:
        # Verify rollback + migrate + idempotent re-migrate cleanly
        await conn.execute((SCRIPTS / "rollback_okxlib.sql").read_text())
        await conn.execute((SCRIPTS / "migrate_okxlib.sql").read_text())
        await conn.execute((SCRIPTS / "migrate_okxlib.sql").read_text())
        yield conn, symbols
    finally:
        await conn.execute("DELETE FROM okxlib.library_cycle_feedback")
        await conn.execute("DELETE FROM okxlib.library_cycle_review_claims")
        await conn.execute("DELETE FROM okxlib.library_cycle_reviews")
        await conn.execute("DELETE FROM okxlib.library_cycles")
        if symbols:
            await conn.execute(
                "DELETE FROM public.library_cycles WHERE symbol = ANY($1::text[])",
                symbols,
            )
            await conn.execute(
                "DELETE FROM public.feature_hourly WHERE symbol = ANY($1::text[])",
                symbols,
            )
        await conn.close()


async def test_okxlib_backfill_supersede_hourly_and_public_isolation(okxlib_db):
    """End-to-end DB check: schema contract, backfill, supersede, hourly, isolation."""
    conn, symbols = okxlib_db
    sym_wick = f"OKXV3W-{uuid4().hex[:6]}-USDT-SWAP"
    sym_live = f"OKXV3L-{uuid4().hex[:6]}-USDT-SWAP"
    canary_sym = f"PUBCAN-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([sym_wick, sym_live, canary_sym])

    # Verify all 4 okxlib tables & frozen contract columns exist
    cols = {
        r["column_name"]
        for r in await conn.fetch(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'okxlib' AND table_name = 'library_cycles'"
        )
    }
    required_cols = {
        "id",
        "symbol",
        "direction",
        "kind",
        "status",
        "start_at",
        "start_price",
        "trigger_at",
        "extreme_at",
        "extreme_price",
        "low_at",
        "low_price",
        "end_at",
        "end_reason",
        "evaluated_at",
        "base30",
        "move_pct",
        "fall_pct",
        "hours_up",
        "hours_down",
        "sources",
        "prior_high_close",
        "breakout_at",
        "profile",
        "top_at",
        "top_price",
        "rise_pct",
        "updated_at",
    }
    assert required_cols <= cols

    # Seed public.library_cycles canary to assert zero mutation of public.*
    pub_before = await conn.fetchval("SELECT count(*) FROM public.library_cycles")
    await conn.execute(
        """
        INSERT INTO public.library_cycles (
            symbol, direction, kind, status, start_at, start_price,
            trigger_at, extreme_at, extreme_price, low_at, low_price,
            end_at, end_reason, evaluated_at, move_pct, fall_pct,
            hours_up, hours_down, sources
        ) VALUES (
            $1, 'up', 'fast', 'complete', $2, 1.0,
            $3, $4, 1.5, $5, 1.0,
            $5, 'round_trip', $5, 0.5, 33.3,
            5, 2, ARRAY['detector']
        )
        """,
        canary_sym,
        T0,
        T0 + HOUR,
        T0 + 5 * HOUR,
        T0 + 7 * HOUR,
    )
    pub_with_canary = await conn.fetchval("SELECT count(*) FROM public.library_cycles")
    assert pub_with_canary == pub_before + 1

    # Write hourly history (prior 7d downtrend from 0.25 -> 0.11 so no prior cycle,
    # followed by 12-04 crash wick + NULL open edge bar + rally above 0.25)
    prior_168 = [
        _bar(h, 0.25 if h <= -50 else round(0.25 - (h + 50) * (0.14 / 50), 6))
        for h in range(-168, 0)
    ]
    wick_bars = [
        *prior_168,
        *(_bar(h, 0.106, open_=0.106, high=0.108, low=0.105) for h in range(23)),
        _bar(23, 0.100, open_=0.103, high=0.104, low=0.055),  # crash wick
        _bar(24, 0.104, open_=0.101, high=0.106, low=0.101),  # snapped non-wick start
        _bar(25, 0.125, open_=0.104, high=0.128, low=0.104),  # trigger
        _bar(35, 0.630, open_=0.580, high=0.634, low=0.575),  # top > prior 0.25
        *(_bar(h, 0.095, open_=0.098, high=0.100, low=0.094) for h in range(36, 90)),
    ]
    await _write_public_hourly(conn, sym_wick, wick_bars)
    # Explicitly test NULL open fallback in public.feature_hourly
    await conn.execute(
        "UPDATE public.feature_hourly SET open = NULL WHERE symbol = $1 AND hour = $2",
        sym_wick,
        T0 + 25 * HOUR,
    )

    # 1) Dry-run writes nothing to okxlib.library_cycles
    now_done = T0 + 92 * HOUR
    dry = await okx_v3.backfill_okxlib(conn, now_done, apply=False, symbols=[sym_wick])
    assert dry["mode"] == "dry-run"
    assert dry["totals"]["inserted"] == 1
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM okxlib.library_cycles WHERE symbol = $1", sym_wick
        )
        == 0
    )

    # 2) Apply populates okxlib.library_cycles + generated columns + 7d rebound gate
    applied = await okx_v3.backfill_okxlib(
        conn, now_done, apply=True, symbols=[sym_wick]
    )
    assert applied["mode"] == "apply"
    assert applied["totals"]["inserted"] == 1
    row = await conn.fetchrow(
        "SELECT * FROM okxlib.library_cycles WHERE symbol = $1", sym_wick
    )
    assert row["status"] == "complete"
    assert row["start_at"] == T0 + 24 * HOUR
    assert row["start_price"] == pytest.approx(0.101)
    assert row["top_at"] == T0 + 35 * HOUR
    assert row["top_price"] == pytest.approx(0.634)
    assert row["rise_pct"] == pytest.approx((0.634 / 0.101 - 1.0) * 100.0)
    assert row["prior_high_close"] == pytest.approx(0.25)
    assert row["breakout_at"] == T0 + 35 * HOUR

    # 3) Seed an applied adjust review + user feedback, verify re-run KEEPS exact id
    raw_old = {
        "start_at": row["start_at"].isoformat(),
        "extreme_at": row["extreme_at"].isoformat(),
        "end_at": row["end_at"].isoformat(),
    }
    await conn.execute(
        "UPDATE okxlib.library_cycles SET start_at = $2 WHERE id = $1",
        row["id"],
        row["start_at"] - 2 * HOUR,
    )
    await conn.execute(
        "INSERT INTO okxlib.library_cycle_reviews "
        "(cycle_id, symbol, trigger_at, verdict, error, old_bounds, applied) "
        "VALUES ($1, $2, $3, 'adjust', 'start', $4::jsonb, TRUE)",
        row["id"],
        sym_wick,
        row["trigger_at"],
        json.dumps(raw_old),
    )
    await conn.execute(
        "INSERT INTO okxlib.library_cycle_feedback "
        "(cycle_id, symbol, trigger_at, source, label, note) "
        "VALUES ($1, $2, $3, 'user', 'wrong', '起点微调')",
        row["id"],
        sym_wick,
        row["trigger_at"],
    )
    rerun = await okx_v3.backfill_okxlib(conn, now_done, apply=True, symbols=[sym_wick])
    assert rerun["totals"]["kept"] == 1
    assert rerun["totals"]["superseded"] == 0
    assert rerun["totals"]["inserted"] == 0

    # 4) Direct supersede_cycle marks superseded without deleting & clears side effects
    sup = await okx_v3.supersede_cycle(conn, row["id"], now=now_done)
    assert sup is not None
    assert sup["reviews_unapplied"] == 1
    assert len(sup["resolved_feedback_ids"]) == 1
    sup_row = await conn.fetchrow(
        "SELECT status, sources, end_at FROM okxlib.library_cycles WHERE id = $1",
        row["id"],
    )
    assert sup_row["status"] == "superseded"
    assert "superseded_detector" in sup_row["sources"]
    assert "detector" not in sup_row["sources"]
    assert sup_row["end_at"] is not None

    # 5) Live hourly tick detects open -> complete cycle in okxlib.* only
    live_t0 = T0 + 10 * DAY
    live_bars = [
        *(_bar(h, 1.00, base=live_t0) for h in range(25)),
        _bar(25, 1.30, open_=1.05, high=1.35, low=1.05, base=live_t0),
        _bar(30, 1.80, open_=1.60, high=1.82, low=1.58, base=live_t0),
        *(
            _bar(h, 0.95, open_=0.96, high=0.98, low=0.94, base=live_t0)
            for h in range(31, 82)
        ),
    ]
    await _write_public_hourly(conn, sym_live, live_bars)
    async with conn.transaction():
        await okx_v3.run_okxlib_hourly(
            conn, live_t0 + 32 * HOUR + timedelta(minutes=18)
        )
    mid_live = await conn.fetchrow(
        "SELECT status FROM okxlib.library_cycles WHERE symbol = $1", sym_live
    )
    assert mid_live is not None and mid_live["status"] == "open"

    async with conn.transaction():
        await okx_v3.run_okxlib_hourly(
            conn, live_t0 + 82 * HOUR + timedelta(minutes=18)
        )
    done_live = await conn.fetchrow(
        "SELECT status, end_reason FROM okxlib.library_cycles WHERE symbol = $1",
        sym_live,
    )
    assert done_live["status"] == "complete"
    assert done_live["end_reason"] == "round_trip"

    # 6) public.library_cycles was NEVER mutated
    assert (
        await conn.fetchval("SELECT count(*) FROM public.library_cycles")
        == pub_with_canary
    )
