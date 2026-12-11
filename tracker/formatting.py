"""Turns batched fills and order events into Telegram HTML messages."""
import html
import re
from collections import defaultdict
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation, localcontext

from .binance import PROFILE_URL as BINANCE_PROFILE_URL, base_asset, direction as binance_direction
from .engine import OrderEvent

ADDRESS_URL = "https://hypurrscan.io/address/{}"
TG_LIMIT = 4000  # Telegram hard limit is 4096 characters
GROUP_MIN_ORDERS = 3  # this many similar orders in a list are summarised as one scaled order
LIQ_WARNING_PERCENT = 5  # flag a position whose mark is this close to its liquidation price


class CoinNames:
    """Maps spot ids like "@107" to readable pairs like "HYPE/USDC"."""

    def __init__(self) -> None:
        self._spot: dict[str, str] = {}

    def load_spot_meta(self, meta: dict) -> None:
        tokens = {t["index"]: t["name"] for t in meta.get("tokens", [])}
        for pair in meta.get("universe", []):
            base, quote = pair["tokens"][0], pair["tokens"][1]
            self._spot[f"@{pair['index']}"] = f"{tokens.get(base, base)}/{tokens.get(quote, quote)}"
            self._spot[pair["name"]] = f"{tokens.get(base, base)}/{tokens.get(quote, quote)}"

    def __call__(self, coin: str) -> str:
        return self._spot.get(coin, coin)


def num(value, places: int | None = None) -> str:
    try:
        d = Decimal(str(value))
    except InvalidOperation:
        return str(value)
    if places is not None:
        d = d.quantize(Decimal(1).scaleb(-places))
    return format(d.normalize() if d else abs(d).normalize(), ",f")  # never "-0"


def short_addr(addr: str) -> str:
    return f"{addr[:6]}…{addr[-4:]}"


def wallet_link(label: str, address: str) -> str:
    """The wallet's label, linking to its Hypurrscan page. Unlabelled wallets show their short address."""
    return f'<a href="{ADDRESS_URL.format(address)}"><b>{html.escape(label)}</b></a>'


def trade_icon(direction: str, is_buy: bool) -> str:
    """Two circles for opening a position, one for closing: green for long, red for short."""
    if direction.startswith("Open ") or " > " in direction:  # "Long > Short" flips into a new position
        return "🟢🟢" if is_buy else "🔴🔴"
    if direction.startswith("Close "):
        return "🟢" if direction.endswith("Long") else "🔴"
    return "🟢" if is_buy else "🔴"


def humanize_status(status: str) -> str:
    return re.sub(r"(?<!^)(?=[A-Z])", " ", status).lower()


def side_word(side: str) -> str:
    return "Buy" if side == "B" else "Sell"


def _fill_group_key(f: dict) -> tuple:
    """Group key for merging fills within a batch (keeps coins, directions and liquidations separate)."""
    return f["coin"], f["side"], f["dir"], bool(f.get("liquidation"))


def _aggregate_fills(fills: list[dict]) -> list[dict]:
    """Merge fills of the same coin and direction in a batch into one line (size-weighted price)."""
    groups: dict[tuple, dict] = {}
    for f in fills:
        key = _fill_group_key(f)
        sz, px = Decimal(f["sz"]), Decimal(f["px"])
        g = groups.get(key)
        if g is None:
            groups[key] = g = {
                "coin": f["coin"], "dir": f["dir"], "side": f["side"], "sz": Decimal(0),
                "notional": Decimal(0), "pnl": Decimal(0), "count": 0, "liq": bool(f.get("liquidation")),
                "crossed": f.get("crossed"),
            }
        g["sz"] += sz
        g["notional"] += sz * px
        g["pnl"] += Decimal(f.get("closedPnl", "0"))
        g["count"] += 1
    return list(groups.values())


def _signed(value: Decimal, places: int) -> str:
    return f"{'+' if value > 0 else ''}{num(value, places)}"


def _pnl(value: Decimal) -> str:
    """Telegram can't color text, so a colored dot next to the number does that job."""
    dot = "🟢" if value > 0 else "🔴" if value < 0 else "⚪"
    # Amounts under a cent keep their digits, or a small loss would read "🔴 PnL 0".
    text = _signed(value, 2) if abs(value) >= Decimal("0.01") else f"{'+' if value > 0 else ''}{_price(value)}"
    return f"{dot} PnL <b>{text}</b>"


def format_fill(g: dict, coin_name) -> str:
    avg_px = g["notional"] / g["sz"] if g["sz"] else Decimal(0)
    icon = trade_icon(g["dir"], g["side"] == "B")
    if g["liq"]:
        icon = "🔥" + icon
    parts = [
        f"{icon} <b>{html.escape(g['dir'])} {num(g['sz'])} {html.escape(coin_name(g['coin']))}</b> "
        f"@ <b>{_price(avg_px)}</b>"
    ]
    if g["count"] > 1:
        parts[0] += f" ({g['count']} fills)"
    details = [f"<b>${num(g['notional'], 2)}</b>"]
    if g["pnl"] != 0:
        details.append(_pnl(g["pnl"]))
    if g["liq"]:
        details.append("liquidation")
    return parts[0] + "\n      " + " · ".join(details)


def order_kind(info: dict | None) -> str:
    if not info:
        return "order"
    ot = info.get("orderType", "Limit")
    if info.get("isTrigger") or "Take Profit" in ot or "Stop" in ot:
        # A trigger that isn't reduce-only opens a position, so it isn't a real TP or SL.
        closes_position = info.get("reduceOnly") or info.get("isPositionTpsl")
        if closes_position and "Take Profit" in ot:
            name = "Take profit"
        elif closes_position and "Stop" in ot:
            name = "Stop loss"
        else:
            name = "Trigger"
        name += " (market)" if "Market" in ot else " (limit)"
        if info.get("isPositionTpsl"):
            name += ", position TP/SL"
        return name
    name = f"{ot} order"
    if info.get("reduceOnly"):
        name += " (reduce-only)"
    return name


ORDER_ICONS = {"new": "📝 New", "canceled": "❌ Canceled", "triggered": "⚡ Triggered", "rejected": "⛔ Rejected"}


@dataclass
class OrderGroup:
    """Similar orders shown as one line, typically a scaled entry or exit."""
    events: list[OrderEvent]


def _event_size(e: OrderEvent):
    o = e.order
    return o.get("origSz") if e.kind != "new" and o.get("origSz") else o.get("sz")


def _group_key(e: OrderEvent) -> tuple | None:
    """Orders with the same key can be summarised. Triggers can't: their prices are the point."""
    if e.kind not in ("new", "canceled") or (e.info or {}).get("isTrigger"):
        return None
    return e.kind, e.status, order_kind(e.info), e.order["coin"], e.order["side"]


def group_orders(events: list[OrderEvent]) -> list[OrderEvent | OrderGroup]:
    """Replace each set of similar orders with one group, placed where its first order was."""
    buckets = defaultdict(list)
    for e in events:
        key = _group_key(e)
        if key is not None:
            buckets[key].append(e)
    items, placed = [], set()
    for e in events:
        key = _group_key(e)
        if key is None or len(buckets[key]) < GROUP_MIN_ORDERS:
            items.append(e)
        elif key not in placed:
            placed.add(key)
            items.append(OrderGroup(buckets[key]))
    return items


def format_group(group: OrderGroup, coin_name) -> str:
    first = group.events[0]
    sizes = [Decimal(_event_size(e)) for e in group.events]
    prices = [Decimal(e.order["limitPx"]) for e in group.events]
    total = sum(sizes)
    notional = sum(s * p for s, p in zip(sizes, prices))
    # Weighted by size, which is what the average entry works out to if everything fills.
    avg = notional / total if total else sum(prices) / len(prices)
    # One decimal place beyond the prices themselves: 78,293.8 rather than 78,293.777322.
    avg_places = max(max(-p.normalize().as_tuple().exponent for p in prices), 0) + 1
    kind = order_kind(first.info).replace("order", "orders", 1)
    line = (
        f"{ORDER_ICONS[first.kind]} {len(group.events)} {kind}: <b>{side_word(first.order['side'])} "
        f"{num(total)} {html.escape(coin_name(first.order['coin']))}</b> · avg <b>{num(avg, avg_places)}</b> "
        f"· range {num(min(prices))} – {num(max(prices))} · ${num(notional, 2)}"
    )
    if first.status not in ("open", "canceled"):
        line += f" <i>({humanize_status(first.status)})</i>"
    return line


def format_order(e: OrderEvent, coin_name) -> str:
    o, info = e.order, e.info or {}
    sz = _event_size(e)
    line = (
        f"{ORDER_ICONS[e.kind]} {order_kind(e.info)}: <b>{side_word(o['side'])} "
        f"{num(sz)} {html.escape(coin_name(o['coin']))}</b>"
    )
    is_trigger = info.get("isTrigger")
    if is_trigger and info.get("triggerPx"):
        # The condition reads "Price above 89.1", so only its direction adds anything.
        direction = re.search(r"above|below", info.get("triggerCondition") or "")
        word = f"trigger {direction.group()}" if direction else "trigger"
        line += f" · {word} <b>{num(info['triggerPx'])}</b>"
        if "Limit" in info.get("orderType", ""):
            line += f" · limit <b>{num(o['limitPx'])}</b>"
    else:
        line += f" @ <b>{num(o['limitPx'])}</b> · ${num(Decimal(sz) * Decimal(o['limitPx']), 2)}"
    if e.status not in ("open", "canceled", "triggered", "rejected"):
        line += f" <i>({humanize_status(e.status)})</i>"
    return line


def format_update(label: str, address: str, fills: list[dict], orders: list[OrderEvent], coin_name) -> list[str]:
    lines = [wallet_link(label, address)]
    agg = _aggregate_fills(fills)
    if agg:
        lines.append("")
        lines.extend(format_fill(g, coin_name) for g in agg)
    if orders:
        lines.append("")
        lines.append("<u>Orders</u>")
        lines.extend(
            format_group(item, coin_name) if isinstance(item, OrderGroup) else format_order(item, coin_name)
            for item in group_orders(orders)
        )
    return split_message(lines)


def format_order_details(label: str, address: str, orders: list[OrderEvent], coin_name) -> list[str]:
    """Every order in a batch, one per line. Empty if the batch had nothing summarised."""
    if not any(isinstance(item, OrderGroup) for item in group_orders(orders)):
        return []
    lines = [wallet_link(label, address), f"<u>All orders from that update ({len(orders)})</u>"]
    lines.extend(format_order(e, coin_name) for e in orders)
    return split_message(lines)


def split_message(lines: list[str]) -> list[str]:
    chunks, cur = [], ""
    for line in lines:
        if cur and len(cur) + len(line) + 1 > TG_LIMIT:
            chunks.append(cur)
            cur = lines[0] + " (cont.)"
        cur = f"{cur}\n{line}" if cur else line
    if cur:
        chunks.append(cur)
    return chunks


def _price(value) -> str:
    """Significant figures, not decimal places, so a 0.004 liquidation price doesn't become 0."""
    with localcontext() as ctx:
        ctx.prec = 6
        return num(+Decimal(value))


def _liquidation(price, mark: Decimal) -> str:
    """Liquidation price, how far the mark is from it, and a warning when that's close."""
    liq = Decimal(price)
    away = abs(liq - mark) / mark * 100
    if away > 100:  # with almost no risk, a figure like "1,383,647% away" is only noise
        return f"🟠 Liq <b>{_price(liq)}</b>"
    warning = " ⚠️" if away <= LIQ_WARNING_PERCENT else ""
    return f"🟠 Liq <b>{_price(liq)}</b> ({num(away, 1)}% away){warning}"


def format_position(position: dict, coin_name) -> str:
    size = Decimal(position["szi"])
    value = Decimal(position["positionValue"])
    mark = value / abs(size)
    leverage = position.get("leverage") or {}
    head = (
        f"{'🟢' if size > 0 else '🔴'} <b>{'Long' if size > 0 else 'Short'} {num(abs(size))} "
        f"{html.escape(coin_name(position['coin']))}</b> · <b>${num(value, 2)}</b>"
    )
    if leverage:
        head += f" · {leverage.get('value')}x {html.escape(str(leverage.get('type')))}"
    pnl = _pnl(Decimal(position["unrealizedPnl"]))
    if position.get("returnOnEquity") is not None:
        pnl += f" ({_signed(Decimal(position['returnOnEquity']) * 100, 1)}%)"
    lines = [
        head,
        f"Entry <b>{_price(position['entryPx'])}</b> · Mark <b>{_price(mark)}</b>",
        pnl,
    ]
    if position.get("liquidationPx") is not None:
        lines.append(_liquidation(position["liquidationPx"], mark))
    return "\n      ".join(lines)


def format_positions(label: str, address: str, states: list[dict], coin_name) -> list[str]:
    """The /positions list: largest first, with totals across every dex in states."""
    header = wallet_link(label, address)
    positions = [
        entry["position"] for state in states for entry in state.get("assetPositions", [])
        if Decimal(entry["position"]["szi"]) != 0
    ]
    account = sum(Decimal(state["marginSummary"]["accountValue"]) for state in states)
    if not positions:
        return [f"{header}\nNo open positions. Perp account <b>${num(account, 2)}</b>."]
    positions.sort(key=lambda p: Decimal(p["positionValue"]), reverse=True)
    total = sum(Decimal(p["positionValue"]) for p in positions)
    pnl = sum(Decimal(p["unrealizedPnl"]) for p in positions)
    lines = [
        header,
        f"<u>Positions ({len(positions)})</u>",
        f"Value <b>${num(total, 2)}</b> · {_pnl(pnl)} · Perp account <b>${num(account, 2)}</b>",
    ]
    for p in positions:
        lines.append("")
        lines.append(format_position(p, coin_name))
    return split_message(lines)


def binance_link(label: str, portfolio_id: str) -> str:
    return f'<a href="{BINANCE_PROFILE_URL.format(portfolio_id)}"><b>{html.escape(label)}</b> · Binance</a>'


def _delay(seconds: float) -> str:
    if seconds < 90:
        return f"{seconds:.0f}s"
    if seconds < 5400:
        return f"{seconds / 60:.0f} min"
    return f"{seconds / 3600:.1f} h"


def format_binance_trade(t: dict) -> str:
    notional = t["qty"] * t["price"]
    dir_ = binance_direction(t["side"], t["position_side"])
    head = (
        f"{trade_icon(dir_, t['side'] == 'BUY')} <b>{dir_} {num(t['qty'])} "
        f"{html.escape(t['base'])}</b> @ <b>{_price(t['price'])}</b>"
    )
    details = [f"<b>${num(notional, 2)}</b>"]
    if t["pnl"] != 0:
        details.append(_pnl(t["pnl"]))
    if t["type"]:
        details.append(html.escape(t["type"].lower()))
    if t["more"]:
        details.append("more of an earlier order")
    details.append("made while the bot was offline" if t["missed"] else f"seen after {_delay(t['delay'])}")
    return head + "\n      " + " · ".join(details)


def format_binance_update(label: str, portfolio_id: str, trades: list[dict]) -> list[str]:
    lines = [binance_link(label, portfolio_id), "", f"<u>Trades ({len(trades)})</u>"]
    lines.extend(format_binance_trade(t) for t in trades)
    return split_message(lines)


def _ago(ms: int, now_ms: int) -> str:
    seconds = max(now_ms - ms, 0) / 1000
    if seconds < 3600:
        return f"{seconds / 60:.0f} min ago"
    if seconds < 2 * 86400:
        return f"{seconds / 3600:.0f} h ago"
    return f"{seconds / 86400:.0f} days ago"


def format_binance_position(p: dict, now_ms: int) -> str:
    side = "Long" if p["long"] else "Short"
    dot = "🟢" if p["long"] else "🔴"
    if p["qty"] is None:
        head = f"{dot} <b>{side} {html.escape(p['base'])}</b> · size unknown"
    else:
        head = f"{dot} <b>{side} {num(p['qty'])} {html.escape(p['base'])}</b>"
        price = p["mark"] if p["mark"] is not None else p["entry"]
        if price is not None:
            head += f" · <b>${num(p['qty'] * price, 2)}</b>" + ("" if p["mark"] is not None else " at entry")
    if p["leverage"]:
        head += f" · {html.escape(str(p['leverage']))}x"
    lines = [head]
    prices = []
    if p["entry"] is not None:
        prices.append(f"Entry <b>{_price(p['entry'])}</b>")
    if p["mark"] is not None:
        prices.append(f"Mark <b>{_price(p['mark'])}</b>")
    if p["opened"]:
        prices.append(f"opened {_ago(p['opened'], now_ms)}")
    if prices:
        lines.append(" · ".join(prices))
    if p["pnl"] is not None:
        lines.append(_pnl(p["pnl"]))
    if p.get("partly_closed") and p["qty"] is None:
        lines.append("partly closed since; it opened before the trades the bot can read")
    return "\n      ".join(lines)


def format_binance_positions(label: str, portfolio_id: str, positions: list[dict], how: dict, now_ms: int) -> list[str]:
    header = binance_link(label, portfolio_id)
    source = "shown by the trader" if how["shown"] else "worked out from their trades"
    if not positions:
        lines = [f"{header}\nNo open positions ({source})."]
    else:
        def size(p):
            price = p["mark"] if p["mark"] is not None else p["entry"]
            return p["qty"] * price if p["qty"] is not None and price is not None else Decimal(-1)
        positions = sorted(positions, key=size, reverse=True)
        lines = [header, f"<u>Positions ({len(positions)})</u> · {source}"]
        for p in positions:
            lines += ["", format_binance_position(p, now_ms)]
    if not how["shown"]:
        lines += ["", "<i>This trader hides positions, so these are rebuilt from their completed trades of the "
                      "last 30 days. A position opened before that and never partly closed won't show.</i>"]
        if how["cut_off"]:
            lines.append("<i>They trade a lot, so only their most recent trades were read and some sizes "
                         "may be off.</i>")
    return split_message(lines)


def format_open_orders(
    label: str, address: str, orders: list[dict], coin_name, expand: bool = False
) -> list[str]:
    """The /orders list. Scaled orders are summarised unless expand is set."""
    header = wallet_link(label, address)
    if not orders:
        return [header + "\nNo open orders."]
    lines = [header, f"<u>Open orders ({len(orders)})</u>"]
    ordered = sorted(orders, key=lambda o: (o["coin"], o.get("timestamp", 0)))
    events = [OrderEvent("new", "open", o, o) for o in ordered]
    for item in events if expand else group_orders(events):
        text = format_group(item, coin_name) if isinstance(item, OrderGroup) else format_order(item, coin_name)
        lines.append(text.replace("📝 New ", "• ", 1))
    return split_message(lines)


def is_hl_coin_muted(coin: str, coin_name, muted: set[str]) -> bool:
    if not muted:
        return False
    raw = coin.upper()
    resolved = coin_name(coin).upper()
    candidates = {raw, resolved}
    if "/" in resolved:
        candidates.add(resolved.split("/", 1)[0])
    return bool(candidates & muted)


def is_binance_ticker_muted(trade: dict, muted: set[str]) -> bool:
    if not muted:
        return False
    base = (trade.get("base") or "").upper()
    symbol = (trade.get("symbol") or "").upper()
    return base in muted or symbol in muted or any(base_asset(m) == base for m in muted)


def order_notional(e: OrderEvent) -> Decimal | None:
    """USD notional of an order event, or None when size is 0 (e.g. a position TP/SL)."""
    try:
        sz = Decimal(str(_event_size(e) or 0))
    except InvalidOperation:
        return None
    if sz == 0:
        return None
    info = e.info or {}
    trigger_px = info.get("triggerPx") if info.get("isTrigger") else None
    try:
        px = (Decimal(str(trigger_px)) if trigger_px and Decimal(str(trigger_px)) > 0
              else Decimal(str(e.order.get("limitPx") or 0)))
    except InvalidOperation:
        return None
    return sz * px


def filter_hl_events(
    fills: list[dict], orders: list[OrderEvent], coin_name, muted: set[str], min_notional: Decimal
) -> tuple[list[dict], list[OrderEvent]]:
    """Drop muted coins and alerts smaller than `min_notional` (checked on aggregated fills and scaled groups)."""
    if muted:
        fills = [f for f in fills if not is_hl_coin_muted(f["coin"], coin_name, muted)]
        orders = [e for e in orders if not is_hl_coin_muted(e.order["coin"], coin_name, muted)]
    if min_notional > 0:
        if fills:
            totals: dict[tuple, Decimal] = defaultdict(Decimal)
            for f in fills:
                totals[_fill_group_key(f)] += Decimal(f["sz"]) * Decimal(f["px"])
            fills = [f for f in fills if totals[_fill_group_key(f)] >= min_notional]
        if orders:
            kept: list[OrderEvent] = []
            for item in group_orders(orders):
                if isinstance(item, OrderGroup):
                    total = sum((order_notional(e) or Decimal(0)) for e in item.events)
                    if total >= min_notional:
                        kept.extend(item.events)
                else:
                    n = order_notional(item)
                    if n is None or n >= min_notional:
                        kept.append(item)
            orders = kept
    return fills, orders


def filter_binance_trades(trades: list[dict], muted: set[str], min_notional: Decimal) -> list[dict]:
    """Drop muted tickers and trades smaller than `min_notional`."""
    out = []
    for t in trades:
        if is_binance_ticker_muted(t, muted):
            continue
        if min_notional > 0 and t["qty"] * t["price"] < min_notional:
            continue
        out.append(t)
    return out


def _is_plain_limit(e: OrderEvent) -> bool:
    """True for non-trigger limit orders (including reduce-only), False for TP/SL/triggers."""
    info = e.info or {}
    ot = info.get("orderType", "")
    return not info.get("isTrigger") and "Take Profit" not in ot and "Stop" not in ot


@dataclass
class CoinChaseState:
    """Per-coin state inside a LiveCard, collapsing chase order reprices and blinks."""
    coin: str
    fills: list[dict] = field(default_factory=list)
    prior_fills: dict[tuple[str, str, bool], dict] = field(default_factory=dict)
    active_limits: dict[int, OrderEvent] = field(default_factory=dict)
    inherited_active_oids: dict[int, Decimal] = field(default_factory=dict)  # oid -> remaining sz from prior msg
    last_canceled: dict[str, list[OrderEvent]] = field(default_factory=dict)  # side -> canceled plain limits
    recent_canceled_sides: set[str] = field(default_factory=set)
    other_orders: list[OrderEvent] = field(default_factory=list)  # triggers, rejections, etc.
    reprices: int = 0
    inherited_chase: bool = False

    @classmethod
    def from_session(cls, coin: str, data: dict) -> "CoinChaseState":
        prior: dict[tuple[str, str, bool], dict] = {}
        for item in data.get("fills") or []:
            key = (item["side"], item["dir"], bool(item.get("liq")))
            prior[key] = {
                "sz": Decimal(str(item["sz"])),
                "notional": Decimal(str(item["notional"])),
                "pnl": Decimal(str(item.get("pnl", "0"))),
                "count": int(item.get("count", 0)),
            }
        active_oids = {
            int(oid): Decimal(str(sz))
            for oid, sz in (data.get("active_oids") or {}).items()
            if Decimal(str(sz)) > 0
        }
        return cls(
            coin=coin,
            prior_fills=prior,
            inherited_active_oids=active_oids,
            recent_canceled_sides=set(data.get("recent_canceled_sides") or ()),
            reprices=int(data.get("reprices", 0)),
            inherited_chase=True,
        )

    def to_session_dict(self) -> dict:
        combined: dict[tuple[str, str, bool], dict] = {
            k: dict(v) for k, v in self.prior_fills.items()
        }
        for g in _aggregate_fills(self.fills):
            key = (g["side"], g["dir"], bool(g["liq"]))
            cur = combined.get(key)
            if cur is None:
                combined[key] = {
                    "sz": g["sz"], "notional": g["notional"], "pnl": g["pnl"], "count": g["count"],
                }
            else:
                cur["sz"] += g["sz"]
                cur["notional"] += g["notional"]
                cur["pnl"] += g["pnl"]
                cur["count"] += g["count"]
        active_oids = {str(oid): str(sz) for oid, sz in self.inherited_active_oids.items() if sz > 0}
        for oid, ev in self.active_limits.items():
            active_oids[str(oid)] = str(ev.order["sz"])
        return {
            "reprices": self.reprices,
            "recent_canceled_sides": sorted(self.recent_canceled_sides),
            "active_oids": active_oids,
            "fills": [
                {
                    "side": side, "dir": dir_, "liq": liq,
                    "sz": str(v["sz"]), "notional": str(v["notional"]),
                    "pnl": str(v["pnl"]), "count": v["count"],
                }
                for (side, dir_, liq), v in combined.items() if v["sz"] > 0
            ],
        }

    def is_chasing(self) -> bool:
        return self.reprices > 0 or self.inherited_chase

    def has_active_limit(self) -> bool:
        return bool(self.active_limits or self.inherited_active_oids)

    def is_empty(self) -> bool:
        return not (self.fills or self.active_limits or self.last_canceled or self.other_orders)

    def apply(self, fills: list[dict], orders: list[OrderEvent]) -> None:
        if fills:
            self.fills.extend(fills)
            filled_by_oid: dict[int, Decimal] = defaultdict(Decimal)
            for f in fills:
                if f.get("oid") is not None:
                    filled_by_oid[f["oid"]] += Decimal(f["sz"])
            for oid, filled_sz in filled_by_oid.items():
                ev = self.active_limits.get(oid)
                if ev is not None:
                    rem = Decimal(ev.order["sz"]) - filled_sz
                    if rem <= 0:
                        del self.active_limits[oid]
                    else:
                        updated_order = dict(ev.order, sz=str(rem))
                        self.active_limits[oid] = OrderEvent(ev.kind, ev.status, updated_order, ev.info)
                if oid in self.inherited_active_oids:
                    rem = self.inherited_active_oids[oid] - filled_sz
                    if rem <= 0:
                        del self.inherited_active_oids[oid]
                    else:
                        self.inherited_active_oids[oid] = rem

        # Plain limit orders placed AND canceled within the same 5s batch are chase blinks.
        new_plain_oids = {e.order["oid"] for e in orders if e.kind == "new" and _is_plain_limit(e)}
        canceled_plain_oids = {e.order["oid"] for e in orders if e.kind == "canceled" and _is_plain_limit(e)}
        blink_oids = new_plain_oids & canceled_plain_oids
        if blink_oids:
            self.reprices += len(blink_oids)

        plain_cancels = [
            e for e in orders
            if e.kind == "canceled" and _is_plain_limit(e) and e.order["oid"] not in blink_oids
        ]
        plain_news = [
            e for e in orders
            if e.kind == "new" and _is_plain_limit(e) and e.order["oid"] not in blink_oids
        ]
        others = [e for e in orders if not (_is_plain_limit(e) and e.kind in ("new", "canceled"))]

        new_sides_in_batch = {e.order["side"] for e in plain_news}

        for e in plain_cancels:
            oid = e.order["oid"]
            side = e.order["side"]
            self.active_limits.pop(oid, None)
            self.inherited_active_oids.pop(oid, None)
            if side in new_sides_in_batch or any(ev.order["side"] == side for ev in self.active_limits.values()):
                self.reprices += 1
                self.last_canceled.pop(side, None)
            else:
                self.recent_canceled_sides.add(side)
                if self.reprices > 0:
                    self.last_canceled[side] = [e]
                else:
                    self.last_canceled.setdefault(side, []).append(e)

        for e in plain_news:
            oid = e.order["oid"]
            side = e.order["side"]
            self.inherited_active_oids.pop(oid, None)
            if side in self.recent_canceled_sides:
                self.recent_canceled_sides.discard(side)
                prev = self.last_canceled.pop(side, [])
                self.reprices += max(len(prev), 1)
            self.active_limits[oid] = OrderEvent(e.kind, e.status, dict(e.order), e.info)

        self.other_orders.extend(others)

    def format_fills(self, coin_name) -> list[str]:
        out: list[str] = []
        show_reprices_on_total = self.reprices > 0 and not self.active_limits and not self.last_canceled
        for g in _aggregate_fills(self.fills):
            block = format_fill(g, coin_name)
            prior = self.prior_fills.get((g["side"], g["dir"], bool(g["liq"])))
            if prior and prior["sz"] > 0:
                tot_sz = prior["sz"] + g["sz"]
                tot_notional = prior["notional"] + g["notional"]
                tot_pnl = prior["pnl"] + g["pnl"]
                tot_avg = tot_notional / tot_sz if tot_sz else Decimal(0)
                parts = [
                    f"Chase total: <b>{num(tot_sz)} {html.escape(coin_name(self.coin))}</b> "
                    f"@ <b>{_price(tot_avg)}</b>",
                    f"<b>${num(tot_notional, 2)}</b>",
                ]
                if tot_pnl != 0:
                    parts.append(_pnl(tot_pnl))
                if show_reprices_on_total:
                    parts.append(f"repriced {self.reprices}×")
                    show_reprices_on_total = False
                block += "\n      <i>" + " · ".join(parts) + "</i>"
            out.append(block)
        return out

    def format_orders(self, coin_name, multi_coin: bool) -> list[str]:
        lines: list[str] = []
        active = list(self.active_limits.values())
        if active:
            for item in group_orders(active):
                line = format_group(item, coin_name) if isinstance(item, OrderGroup) else format_order(item, coin_name)
                if self.is_chasing():
                    line = line.replace("📝 New ", "📝 ", 1)
                lines.append(line)
            if self.reprices > 0:
                lines[-1] += f" <i>(repriced {self.reprices}×)</i>"
        elif self.last_canceled:
            canceled_all = [e for events in self.last_canceled.values() for e in events]
            if self.reprices > 0:
                if self.fills:
                    label = f"{html.escape(coin_name(self.coin))} limit" if multi_coin else "Limit order"
                    lines.append(f"❌ {label} canceled <i>(repriced {self.reprices}×)</i>")
                else:
                    for e in canceled_all:
                        lines.append(format_order(e, coin_name) + f" <i>(repriced {self.reprices}×)</i>")
            else:
                for item in group_orders(canceled_all):
                    lines.append(
                        format_group(item, coin_name) if isinstance(item, OrderGroup) else format_order(item, coin_name)
                    )

        if self.other_orders:
            for item in group_orders(self.other_orders):
                lines.append(
                    format_group(item, coin_name) if isinstance(item, OrderGroup) else format_order(item, coin_name)
                )
        return lines


@dataclass
class LiveCard:
    """In-place live activity card for one (chat, wallet), tracking one or more coins together."""
    message_id: int = 0
    updated_at: float = 0.0
    coins: dict[str, CoinChaseState] = field(default_factory=dict)

    def is_empty(self) -> bool:
        return not any(not cs.is_empty() for cs in self.coins.values())

    def has_active_chase(self) -> bool:
        return any(cs.is_chasing() and cs.has_active_limit() for cs in self.coins.values())

    def apply(
        self, fills: list[dict], orders: list[OrderEvent],
        saved_sessions: dict[str, dict] | None = None,
    ) -> dict[str, CoinChaseState]:
        """Apply a batch grouped by coin. Returns coins whose state is an active chase to persist."""
        fills_by_coin: dict[str, list[dict]] = defaultdict(list)
        orders_by_coin: dict[str, list[OrderEvent]] = defaultdict(list)
        seen_coins: list[str] = []
        for f in fills:
            c = f["coin"]
            if c not in fills_by_coin and c not in orders_by_coin:
                seen_coins.append(c)
            fills_by_coin[c].append(f)
        for e in orders:
            c = e.order["coin"]
            if c not in fills_by_coin and c not in orders_by_coin:
                seen_coins.append(c)
            orders_by_coin[c].append(e)

        chased: dict[str, CoinChaseState] = {}
        for c in seen_coins:
            cs = self.coins.get(c)
            if cs is None:
                saved = saved_sessions.get(c) if saved_sessions else None
                cs = CoinChaseState.from_session(c, saved) if saved else CoinChaseState(coin=c)
            cs.apply(fills_by_coin.get(c, []), orders_by_coin.get(c, []))
            if cs.is_chasing():
                chased[c] = cs
            if cs.is_empty():
                self.coins.pop(c, None)
            else:
                self.coins[c] = cs
        return chased

    def format(self, label: str, address: str, coin_name) -> list[str]:
        header = wallet_link(label, address)
        chasing_states = [cs for cs in self.coins.values() if cs.is_chasing()]
        if chasing_states:
            verb = "Chasing" if any(cs.has_active_limit() for cs in chasing_states) else "Chase"
            names = ", ".join(html.escape(coin_name(cs.coin)) for cs in chasing_states)
            header += f" · 🔄 {verb} <b>{names}</b>"

        lines = [header]
        fill_lines = [line for cs in self.coins.values() for line in cs.format_fills(coin_name)]
        if fill_lines:
            lines.append("")
            lines.extend(fill_lines)

        multi = len(self.coins) > 1
        order_lines: list[str] = []
        for cs in self.coins.values():
            order_lines.extend(cs.format_orders(coin_name, multi))

        if order_lines:
            lines.append("")
            lines.append("<u>Orders</u>")
            lines.extend(order_lines)
        return split_message(lines)
