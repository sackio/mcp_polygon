"""Pure live-alert trigger semantics, shared by the live engine (live_ingest.py, mind_ingest.py) and replay
(alpaca's historical gate, thread-alpaca-1 11-15). No I/O, no globals, no wall clock: every time is passed in, so a
replay at sim time evaluates exactly as live did. Import this module; do not copy it.

Live entry points that use these: live_ingest._on_bar / _on_event / _evaluate_trigger_alerts / _fire_alert,
mind_ingest (mind_sse). Things that stay live-only: the NATS/SSE transports, the sqlite registry, delivery backoff and
the auto-disable counters (constants exported below so replay can mirror them if it wants)."""
import json
from typing import Any, Dict, Optional, Tuple

from simpleeval import EvalWithCompoundTypes

SOURCES = ("quantum_bar", "quantum_trade", "quantum_quote", "quantum_tape", "mind_sse")
TRIGGER_MAX_CONSECUTIVE_ERRORS = 20          # expr raised on N events in a row, none succeeded -> disabled (live)
DELIVERY_MAX_CONSECUTIVE_FAILS_DEFAULT = 20  # env MASSIVE_LIVE_DELIVERY_MAX_FAILS (live)


def sanitize_ticker(ticker: str) -> str:
    """BRK.B -> BRK-B: the wire's subject sanitization. Applied to registered tickers and to mind_sse tickers."""
    return ticker.replace(".", "-")


def bar_fields(market: str, spec_id: str, ticker: str, payload: dict, received_unix_ns: int, unreliable: bool = False) -> dict:
    """quantum_bar fields. payload = the wire msgpack dict (o h l c v n s e sq m nb oa ha). end_ts_ns = bar end."""
    return {
        "market": market, "spec_id": spec_id, "ticker": ticker,
        "open": payload.get("o"), "high": payload.get("h"), "low": payload.get("l"), "close": payload.get("c"),
        "volume": payload.get("v"), "trade_count": payload.get("n"),
        "start_ts_ns": payload.get("s"), "end_ts_ns": payload.get("e"), "sequence": payload.get("sq"),
        "metric": payload.get("m"), "quotes": payload.get("nb"),
        "oc_absent": bool(payload.get("oa", False)), "hl_absent": bool(payload.get("ha", False)),
        "unreliable": unreliable, "received_unix_ns": received_unix_ns, "raw": payload,
    }


def trade_fields(ticker: str, payload: dict) -> dict:
    return {"ticker": ticker, "trade_price": payload.get("price"), "size": payload.get("size"),
            "conditions": payload.get("conditions"), "exchange": payload.get("exchange"), "timestamp_ns": payload.get("timestamp_ns")}


def quote_fields(ticker: str, payload: dict) -> dict:
    bid, ask = payload.get("bid_price"), payload.get("ask_price")
    return {"ticker": ticker, "bid_price": bid, "ask_price": ask, "bid_size": payload.get("bid_size"), "ask_size": payload.get("ask_size"),
            "mid_price": (bid + ask) / 2 if bid is not None and ask is not None else None, "timestamp_ns": payload.get("timestamp_ns")}


def tape_fields(ticker: str, payload: dict) -> dict:
    """kind-dependent price split: sweep/block -> trade_price, absorption -> quote_midpoint, iceberg/queue_depletion/flicker
    -> quote_level; the others None. strength may be None (a comparison on it raises: normal). event_type = kind."""
    kind, price = payload.get("kind"), payload.get("price")
    return {"kind": kind,
            "trade_price": price if kind in ("sweep", "block") else None,
            "quote_midpoint": price if kind == "absorption" else None,
            "quote_level": price if kind in ("iceberg", "queue_depletion", "flicker") else None,
            "size": payload.get("size"), "strength": payload.get("strength"), "direction": payload.get("direction"),
            "timestamp_ns": payload.get("timestamp_ns"), "ticker": ticker}


def mind_fields(payload: dict, received_unix_ns: int) -> dict:
    """mind_sse: the SSE JSON payload as-is plus received_unix_ns. Evaluated once per ticker in payload['tickers'] (article
    frames) else under payload ticker/subject; event_type = the SSE event name. Live drops frames whose observed_at is
    older than MIND_MAX_STALENESS_HOURS."""
    f = dict(payload); f["received_unix_ns"] = received_unix_ns
    return f


def matches_filter(condition: dict, source: str, event_type: Optional[str], fields: dict) -> bool:
    if condition.get("event_type") and condition["event_type"] != event_type:
        return False
    if source == "quantum_bar" and condition.get("spec_id") and fields.get("spec_id") != condition["spec_id"]:
        return False
    return True


def eval_expr(expr: str, fields: dict, refs: Optional[dict] = None) -> bool:
    """refs = this OWNER's references for this ticker: {ref_key: value, f'{ref_key}_updated_unix_ns': ns}. Raises on a bad
    expr / missing field (live counts consecutive raises; see TRIGGER_MAX_CONSECUTIVE_ERRORS)."""
    names = {**fields, **refs} if refs else fields
    return bool(EvalWithCompoundTypes(names=names).eval(expr))


def step(condition: dict, satisfied: bool, was_satisfied: bool, last_fire_s: Optional[float], now_s: float) -> Tuple[bool, bool, Optional[float]]:
    """One evaluation's outcome -> (fire, new_was_satisfied, new_last_fire_s), per (alert, ticker).
    Edge-triggered by default (fires on false->true, re-arms on true->false); condition['repeat'] fires on every
    satisfied event. cooldown_s suppresses a fire within cooldown of the last FIRE (per alert+ticker); an edge suppressed by
    cooldown still sets was_satisfied (so it will not fire later in that same satisfied run). now_s: live = monotonic,
    replay = sim seconds."""
    def cool_ok():
        cd = condition.get("cooldown_s")
        return not cd or last_fire_s is None or now_s - last_fire_s >= cd
    if condition.get("repeat"):
        if satisfied and cool_ok():
            return True, was_satisfied, now_s
        return False, was_satisfied, last_fire_s
    if satisfied and not was_satisfied:
        if cool_ok():
            return True, True, now_s
        return False, True, last_fire_s
    if not satisfied and was_satisfied:
        return False, False, last_fire_s
    return False, was_satisfied, last_fire_s


def fire_payload(source: str, ticker: str, event_type: Optional[str], eval_fields: dict, fired_unix_ns: int) -> dict:
    """fired_unix_ns = wall clock at evaluation (live: receipt, NOT bar end; use fields end_ts_ns for bar end)."""
    return {"source": source, "ticker": ticker, "event_type": event_type, "fields": eval_fields, "fired_unix_ns": fired_unix_ns}


def fire_detail(source: str, ticker: str, expr: str, eval_fields: dict) -> str:
    return f"{source}/{ticker} matched `{expr}` — fields={eval_fields}"


def webhook_body(alert_id: str, condition: dict, detail: str, payload: Optional[dict]) -> dict:
    """http(s) notify_to: POSTed as JSON, 5s timeout, no retry."""
    body = dict(payload) if payload else {}
    body.update({"alert_id": alert_id, "condition": condition, "detail": detail})
    return body


def atc_content(alert_id: str, condition: dict, detail: str) -> str:
    """Any other notify_to: ATC POST /messages {to: notify_to, from: ATC_FROM, subject: 'live engine alert', content: this}."""
    brief = {k: v for k, v in condition.items() if k not in ("tickers", "expr")}
    if "tickers" in condition:
        brief["n_tickers"] = len(condition["tickers"] or [])
    return f"live engine alert fired (id={alert_id})\ncondition: {json.dumps(brief)}\n{detail}"
