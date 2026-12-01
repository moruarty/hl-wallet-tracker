"""Ticker mutes (/mute, /unmute) and minimum alert size (/filter) for Hyperliquid and Binance."""
import asyncio
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from tests.test_binance import NOW, PID
from tests.test_bot import ALLOWED, OTHER, WALLET, handles, make_bot
from tests.test_engine import full_order, take_profit
from tracker.engine import OrderEvent


def run(bot, fn, *args, chat_id=ALLOWED):
    update = SimpleNamespace(effective_chat=SimpleNamespace(id=chat_id))
    asyncio.run(fn(update, SimpleNamespace(args=list(args))))
    return bot._reply.call_args.args[1]


def hl_fill(coin, sz, px, oid=1, tid=1, dir_="Open Long"):
    return {"coin": coin, "px": px, "sz": sz, "side": "B", "time": 1000, "startPosition": "0",
            "dir": dir_, "closedPnl": "0", "hash": "0x", "oid": oid, "crossed": True,
            "fee": "0", "tid": tid, "feeToken": "USDC"}


def b_trade(base, qty, price, symbol=None):
    return {"symbol": symbol or f"{base}USDT", "base": base, "side": "BUY", "position_side": "LONG",
            "type": "MARKET", "qty": Decimal(str(qty)), "price": Decimal(str(price)),
            "pnl": Decimal(0), "time": NOW, "delay": 5.0, "missed": False, "more": False}


@pytest.mark.parametrize("cmd", ["/mute", "/unmute", "/filter"])
def test_filter_and_mute_commands_are_gated(tmp_path, cmd):
    bot = make_bot(tmp_path)
    assert handles(bot, ALLOWED, cmd)
    assert not handles(bot, OTHER, cmd)


def test_mute_list_unmute_for_binance_and_hl(tmp_path):
    bot = make_bot(tmp_path)
    bot.storage.track_binance(ALLOWED, PID, "big eagle")
    bot.storage.track(ALLOWED, WALLET, "main")

    assert "No tickers muted" in run(bot, bot.cmd_mute)

    # Label with spaces + lowercase ticker
    assert "Muted <b>1000PEPE</b> for <b>big eagle</b>" in run(bot, bot.cmd_mute, "big", "eagle", "1000pepe")
    assert "already muted" in run(bot, bot.cmd_mute, "BIG", "EAGLE", "1000PEPE")
    # By wallet address for HL
    assert "Muted <b>ETH</b> for <b>main</b>" in run(bot, bot.cmd_mute, WALLET, "eth")

    listing = run(bot, bot.cmd_mute)
    assert "big eagle (Binance)" in listing and "1000PEPE" in listing
    assert "main" in listing and "ETH" in listing

    wallets_list = run(bot, bot.cmd_list)
    assert "muted: <code>1000PEPE</code>" in wallets_list
    assert "muted: <code>ETH</code>" in wallets_list

    # Unmute works and reports if already unmuted
    assert "Unmuted <b>1000PEPE</b> for <b>big eagle</b>" in run(bot, bot.cmd_unmute, "big", "eagle", "1000pepe")
    assert "isn't muted" in run(bot, bot.cmd_unmute, "big", "eagle", "1000PEPE")

    # Unknown label rejected
    assert "matches" in run(bot, bot.cmd_mute, "nobody", "BTC")
    assert "matches" in run(bot, bot.cmd_unmute, "nobody", "BTC")


def test_untrack_clears_mutes_for_that_chat(tmp_path):
    bot = make_bot(tmp_path)
    bot.storage.track_binance(ALLOWED, PID, "eagle")
    bot.storage.mute_ticker(ALLOWED, PID, "1000PEPE")
    run(bot, bot.cmd_untrack_binance, "eagle")
    assert bot.storage.muted_tickers(ALLOWED, PID) == set()


def test_binance_notify_respects_per_chat_mutes_and_min_filter(tmp_path):
    bot = make_bot(tmp_path, allowed=frozenset({ALLOWED, OTHER}))
    bot.storage.track_binance(ALLOWED, PID, "eagle")
    bot.storage.track_binance(OTHER, PID, "eagle")
    bot.storage.mute_ticker(ALLOWED, PID, "1000PEPE")
    bot.storage.set_min_notional(ALLOWED, Decimal("1000"))
    bot._send = AsyncMock()

    trades = [
        b_trade("1000PEPE", 1_000_000, "0.01"),  # $10,000, but muted in ALLOWED
        b_trade("DOGE", 1000, "0.2"),            # $200, below $1,000 filter in ALLOWED
        b_trade("BTC", "0.05", "60000"),         # $3,000, passes both
    ]
    asyncio.run(bot.notify_binance(PID, trades))

    by_chat = {c.args[0]: c.args[1] for c in bot._send.await_args_list}
    assert "BTC" in by_chat[ALLOWED]
    assert "1000PEPE" not in by_chat[ALLOWED] and "DOGE" not in by_chat[ALLOWED]
    assert "1000PEPE" in by_chat[OTHER] and "DOGE" in by_chat[OTHER] and "BTC" in by_chat[OTHER]


def test_binance_mute_matches_full_symbol_and_suppresses_empty_message(tmp_path):
    bot = make_bot(tmp_path)
    bot.storage.track_binance(ALLOWED, PID, "eagle")
    bot.storage.mute_ticker(ALLOWED, PID, "1000PEPEUSDT")
    bot._send = AsyncMock()

    asyncio.run(bot.notify_binance(PID, [b_trade("1000PEPE", 500_000, "0.01", symbol="1000PEPEUSDT")]))
    bot._send.assert_not_awaited()


def test_hl_notify_respects_mutes_including_spot_names(tmp_path):
    bot = make_bot(tmp_path)
    bot.coin_names.load_spot_meta({
        "tokens": [{"index": 0, "name": "USDC"}, {"index": 1, "name": "HYPE"}],
        "universe": [{"index": 107, "name": "@107", "tokens": [1, 0]}],
    })
    bot.storage.track(ALLOWED, WALLET, "whale")
    bot.storage.mute_ticker(ALLOWED, WALLET, "HYPE")
    bot.storage.mute_ticker(ALLOWED, WALLET, "xyz:COIN")
    bot._send = AsyncMock()

    fills = [hl_fill("@107", "100", "20", oid=1, tid=1), hl_fill("ETH", "1", "3000", oid=2, tid=2)]
    orders = [
        OrderEvent("new", "open", full_order(10, coin="xyz:COIN", limitPx="200", sz="10"),
                   full_order(10, coin="xyz:COIN", limitPx="200", sz="10")),
        OrderEvent("new", "open", full_order(11, coin="BTC", limitPx="70000", sz="0.1"),
                   full_order(11, coin="BTC", limitPx="70000", sz="0.1")),
    ]
    asyncio.run(bot.notify(WALLET, fills, orders))

    text = bot._send.await_args.args[1]
    assert "ETH" in text and "BTC" in text
    assert "HYPE" not in text and "xyz:COIN" not in text


def test_hl_min_filter_handles_aggregated_fills_scaled_orders_and_position_tpsl(tmp_path):
    bot = make_bot(tmp_path)
    bot.storage.track(ALLOWED, WALLET, "whale")
    bot.storage.set_min_notional(ALLOWED, Decimal("1000"))
    bot._send = AsyncMock()

    # Partial fills of same order (3 x $400 = $1,200) -> kept; small fill ($200) -> dropped
    fills = [
        hl_fill("ETH", "0.2", "2000", oid=1, tid=1),
        hl_fill("ETH", "0.2", "2000", oid=1, tid=2),
        hl_fill("ETH", "0.2", "2000", oid=1, tid=3),
        hl_fill("DOGE", "1000", "0.2", oid=2, tid=4),
    ]
    # Small single limit ($500) -> dropped
    small_single = OrderEvent("new", "open", full_order(10, coin="SOL", limitPx="100", sz="5"),
                              full_order(10, coin="SOL", limitPx="100", sz="5"))
    # Small scaled group (3 x $100 = $300) -> dropped
    small_scale = [
        OrderEvent("new", "open", full_order(20 + i, coin="ARB", limitPx="1", sz="100"),
                   full_order(20 + i, coin="ARB", limitPx="1", sz="100"))
        for i in range(3)
    ]
    # Large scaled group (4 x $300 = $1,200) -> kept
    large_scale = [
        OrderEvent("new", "open", full_order(30 + i, coin="BTC", limitPx="60000", sz="0.005"),
                   full_order(30 + i, coin="BTC", limitPx="60000", sz="0.005"))
        for i in range(4)
    ]
    # Zero-size position TP/SL -> always kept
    pos_tp = take_profit(40, coin="LINK", sz="0", origSz="0", isPositionTpsl=True)
    pos_tp_event = OrderEvent("new", "open", pos_tp, pos_tp)

    asyncio.run(bot.notify(WALLET, fills, [small_single, *small_scale, *large_scale, pos_tp_event]))

    text = bot._send.await_args.args[1]
    assert "ETH" in text and "DOGE" not in text
    assert "BTC" in text and "LINK" in text
    assert "SOL" not in text and "ARB" not in text


def test_hl_notify_sends_nothing_when_all_events_filtered(tmp_path):
    bot = make_bot(tmp_path)
    bot.storage.track(ALLOWED, WALLET, "whale")
    bot.storage.set_min_notional(ALLOWED, Decimal("1000"))
    bot._send = AsyncMock()

    asyncio.run(bot.notify(WALLET, [hl_fill("DOGE", "100", "0.2")], []))
    bot._send.assert_not_awaited()


def test_filter_command_parsing_and_display(tmp_path):
    bot = make_bot(tmp_path)
    bot.storage.track(ALLOWED, WALLET, "whale")

    assert "No minimum alert size" in run(bot, bot.cmd_filter)
    assert "Filtering alerts below <b>$1,000</b>" in run(bot, bot.cmd_filter, "1000")
    assert bot.storage.min_notional(ALLOWED) == Decimal("1000")
    assert "Minimum alert size in this chat: <b>$1,000</b>" in run(bot, bot.cmd_filter)
    assert "Minimum alert size: <b>$1,000</b>" in run(bot, bot.cmd_list)

    assert "Filtering alerts below <b>$2,500.5</b>" in run(bot, bot.cmd_filter, "$2,500.50")
    assert "must be 0 or greater" in run(bot, bot.cmd_filter, "-50")
    assert "Enter a USD number" in run(bot, bot.cmd_filter, "abc")
    assert bot.storage.min_notional(ALLOWED) == Decimal("2500.50")

    assert "turned off" in run(bot, bot.cmd_filter, "off")
    assert bot.storage.min_notional(ALLOWED) == Decimal(0)

    run(bot, bot.cmd_filter, "500")
    assert "turned off" in run(bot, bot.cmd_filter, "0")
    assert bot.storage.min_notional(ALLOWED) == Decimal(0)
