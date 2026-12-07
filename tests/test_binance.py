"""Binance lead traders: spotting new trades, measuring their delay, and the Telegram commands."""
import asyncio
import csv
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from tests.test_bot import ALLOWED, OTHER, handles, make_bot
from tracker import binance
from tracker.binance import BinanceError, BinancePoller, direction, latency_summary
from tracker.formatting import format_binance_update
from tracker.storage import Storage

PID = "5075281354358777856"
NOW = 1_800_000_000_000


def trade(t, symbol="BTCUSDT", side="BUY", pos="LONG", qty="1", price="70000", pnl="0", kind="MARKET"):
    return {"symbol": symbol, "side": side, "positionSide": pos, "orderTime": t, "orderUpdateTime": t,
            "executedQty": qty, "avgPrice": price, "totalPnl": pnl, "type": kind,
            "baseAsset": symbol.removesuffix("USDT"), "quoteAsset": "USDT"}


class FakeClient:
    def __init__(self, trades=()):
        self.list = list(trades)  # newest first, as Binance returns them
        self.pages = []

    async def trades(self, pid, start, end, page=1):
        self.pages.append(page)
        size = binance.PAGE_SIZE
        return self.list[(page - 1) * size: page * size]


def make_poller(tmp_path, trades=()):
    sent = []

    async def notify(pid, new):
        sent.append(new)

    storage = Storage(str(tmp_path / "t.db"))
    client = FakeClient(trades)
    poller = BinancePoller(client, notify, storage, 15, latency_path=str(tmp_path / "latency.csv"))
    return poller, client, storage, sent


def poll(poller, now=NOW):
    with patch.object(binance, "now_ms", return_value=now):
        asyncio.run(poller.poll(PID))


def test_direction_names():
    assert direction("BUY", "LONG") == "Open Long" and direction("SELL", "LONG") == "Close Long"
    assert direction("SELL", "SHORT") == "Open Short" and direction("BUY", "SHORT") == "Close Short"
    assert direction("BUY", "BOTH") == "Buy" and direction("SELL", "BOTH") == "Sell"


def test_existing_trades_are_loaded_silently_then_new_ones_reported(tmp_path):
    poller, client, _, sent = make_poller(tmp_path, [trade(NOW - 60_000)])
    poll(poller)
    assert sent == []
    client.list.insert(0, trade(NOW + 5_000, symbol="ETHUSDT"))
    poll(poller, NOW + 17_000)
    assert len(sent) == 1 and sent[0][0]["symbol"] == "ETHUSDT"
    assert sent[0][0]["delay"] == 12.0
    poll(poller, NOW + 32_000)
    assert len(sent) == 1  # nothing new


def test_json_numbers_keep_their_exact_digits(tmp_path):
    """Binance sends sizes and prices as JSON numbers, which arrive as floats."""
    poller, client, _, sent = make_poller(tmp_path, [])
    poll(poller)
    client.list = [dict(trade(NOW + 1_000), executedQty=14.837, avgPrice=69984.80262, totalPnl=27836.55539876)]
    poll(poller, NOW + 5_000)
    t = sent[0][0]
    assert t["qty"] == Decimal("14.837") and t["price"] == Decimal("69984.80262")
    assert "Open Long 14.837 BTC" in format_binance_update("x", PID, [t])[0]


def test_more_of_an_order_filling_reports_only_the_extra(tmp_path):
    poller, client, _, sent = make_poller(tmp_path, [trade(NOW - 60_000, qty="2", pnl="10")])
    poll(poller)
    client.list[0] = dict(client.list[0], executedQty="5", totalPnl="40", orderUpdateTime=NOW + 1_000)
    poll(poller, NOW + 15_000)
    t = sent[0][0]
    assert t["qty"] == Decimal(3) and t["pnl"] == Decimal(30) and t["more"]


def test_old_resting_limit_order_is_not_re_alerted_after_order_time_expires(tmp_path):
    """A limit order placed >48h ago that fills recently must be alerted once, not spammed every poll."""
    hour = 3600 * 1000
    # Order placed 50h ago, filled 13h ago (matches the real ANTUSDT limit order).
    old_limit = dict(
        trade(NOW - 13 * hour, symbol="ANTUSDT", side="SELL", pos="SHORT", qty="870.32", price="114.9", kind="LIMIT"),
        orderTime=NOW - 50 * hour,
    )
    poller, client, _, sent = make_poller(tmp_path, [])
    poll(poller, NOW - 14 * hour)
    client.list = [old_limit]
    # First seen shortly after fill (orderTime is 37h old): alerted once.
    poll(poller, NOW - 13 * hour + 10_000)
    assert len(sent) == 1
    # Later, orderTime is >48h old while orderUpdateTime is still within the 24h lookback window.
    poll(poller, NOW)
    poll(poller, NOW + 15_000)
    poll(poller, NOW + 30_000)
    assert len(sent) == 1
    # Once it ages past FORGET_AFTER_MS from orderUpdateTime and is no longer returned, it is pruned.
    client.list = []
    poll(poller, NOW - 13 * hour + binance.FORGET_AFTER_MS + 1_000)
    assert poller._seen[PID] == {}


def test_old_resting_limit_order_loaded_on_startup_is_not_spammed(tmp_path):
    hour = 3600 * 1000
    old_limit = dict(
        trade(NOW - 13 * hour, symbol="ANTUSDT", side="SELL", pos="SHORT", qty="870.32", price="114.9", kind="LIMIT"),
        orderTime=NOW - 50 * hour,
    )
    poller, _, _, sent = make_poller(tmp_path, [old_limit])
    poll(poller, NOW)
    poll(poller, NOW + 15_000)
    poll(poller, NOW + 30_000)
    assert sent == []


def test_trades_made_while_the_bot_was_down_are_reported_after_a_restart(tmp_path):
    poller, client, storage, sent = make_poller(tmp_path, [trade(NOW - 60_000)])
    poll(poller)
    client.list.insert(0, trade(NOW + 30_000, symbol="SOLUSDT"))
    restarted = BinancePoller(client, poller._notify, storage, 15, latency_path=poller._latency_path)
    with patch.object(binance, "now_ms", return_value=NOW + 90_000):
        asyncio.run(restarted.poll(PID))
    assert [t["symbol"] for t in sent[0]] == ["SOLUSDT"] and sent[0][0]["missed"]
    assert latency_summary(poller._latency_path) is None  # a restart gap isn't Binance's delay


def test_quiet_trader_still_gets_a_restart_cursor(tmp_path):
    poller, client, storage, sent = make_poller(tmp_path, [])
    poll(poller)
    assert storage.binance_cursor(PID) == NOW


def test_burst_of_trades_reads_more_pages(tmp_path):
    poller, client, _, sent = make_poller(tmp_path, [trade(NOW - 60_000)])
    poll(poller)
    burst = [trade(NOW + i * 10, qty=str(i + 1)) for i in range(45)]
    client.list = list(reversed(burst)) + client.list
    client.pages.clear()
    poll(poller, NOW + 15_000)
    assert client.pages == [1, 2, 3] and len(sent[0]) == 45


def test_delays_are_recorded_and_summarised(tmp_path):
    poller, client, _, _ = make_poller(tmp_path, [])
    poll(poller)
    client.list = [trade(NOW + 2_000, symbol="B"), trade(NOW + 1_000, symbol="A")]
    poll(poller, NOW + 12_000)
    with open(poller._latency_path, newline="") as f:
        rows = list(csv.DictReader(f))
    assert [(r["symbol"], r["delay_s"]) for r in rows] == [("A", "11.0"), ("B", "10.0")]
    assert latency_summary(poller._latency_path)["max"] == 11.0


def test_message_shows_direction_value_pnl_and_delay():
    t = {"symbol": "BTCUSDT", "base": "BTC", "side": "SELL", "position_side": "LONG", "type": "MARKET",
         "qty": Decimal("14.837"), "price": Decimal("69984.80262"), "pnl": Decimal("27836.555"),
         "time": NOW, "delay": 14.2, "missed": False, "more": False}
    text = format_binance_update("熬鹰资本", PID, [t])[0]
    assert f'href="https://www.binance.com/en/copy-trading/lead-details/{PID}"' in text
    assert "🟢 <b>Close Long 14.837 BTC</b> @ <b>69,984.8</b>" in text
    assert "🟢 PnL <b>+27,836.56</b> · market · seen after 14s" in text


def test_commands_are_gated(tmp_path):
    bot = make_bot(tmp_path)
    for cmd in ("/track_binance", "/untrack_binance", "/binance_delay"):
        assert handles(bot, ALLOWED, cmd) and not handles(bot, OTHER, cmd)


def run(bot, fn, *args):
    update = SimpleNamespace(effective_chat=SimpleNamespace(id=ALLOWED))
    asyncio.run(fn(update, SimpleNamespace(args=list(args))))
    return bot._reply.call_args.args[1]


def binance_bot(tmp_path, search=(), detail=None):
    bot = make_bot(tmp_path)
    bot.binance = SimpleNamespace(
        search=AsyncMock(return_value=list(search)),
        detail=AsyncMock(return_value=detail or {"nickname": "熬鹰资本", "positionShow": False}),
    )
    return bot


def test_track_by_name_uses_the_nickname_as_label(tmp_path):
    bot = binance_bot(tmp_path, [{"nickname": "熬鹰资本", "leadPortfolioId": PID}])
    text = run(bot, bot.cmd_track_binance, "熬鹰资本")
    assert "Now tracking" in text and PID in text and "hides open positions" in text
    assert [(t.address, t.label) for t in bot.storage.all_binance()] == [(PID, "熬鹰资本")]
    assert bot.binance_poller._traders == {PID}


def test_track_by_link_with_a_label(tmp_path):
    bot = binance_bot(tmp_path)
    run(bot, bot.cmd_track_binance, f"https://www.binance.com/en/copy-trading/lead-details/{PID}?ref=x", "eagle")
    assert [(t.address, t.label) for t in bot.storage.all_binance()] == [(PID, "eagle")]


def test_unknown_id_is_refused(tmp_path):
    bot = binance_bot(tmp_path)
    bot.binance.detail = AsyncMock(side_effect=BinanceError("not found"))
    assert "no lead trader" in run(bot, bot.cmd_track_binance, "1234567890123456789")
    assert bot.storage.all_binance() == []


def test_inexact_name_lists_close_matches(tmp_path):
    bot = binance_bot(tmp_path, [{"nickname": "熬鹰资本2", "leadPortfolioId": "111111111111111111"}])
    text = run(bot, bot.cmd_track_binance, "熬鹰")
    assert "Close matches" in text and "111111111111111111" in text
    assert bot.storage.all_binance() == []


def test_binance_outage_gets_a_friendly_reply(tmp_path):
    bot = binance_bot(tmp_path)
    bot.binance.search = AsyncMock(side_effect=BinanceError("busy"))
    assert "Couldn't reach Binance" in run(bot, bot.cmd_track_binance, "someone")


def test_untrack_forgets_the_restart_cursor_and_list_shows_both_kinds(tmp_path):
    bot = binance_bot(tmp_path, [{"nickname": "熬鹰资本", "leadPortfolioId": PID}])
    run(bot, bot.cmd_track_binance, "熬鹰资本")
    bot.storage.track(ALLOWED, "0x" + "ab" * 20, "hl")
    text = run(bot, bot.cmd_list)
    assert "Tracked wallets (1)" in text and "Binance traders (1)" in text
    bot.storage.set_binance_cursor(PID, NOW)
    assert "Stopped tracking" in run(bot, bot.cmd_untrack_binance, "熬鹰资本")
    assert bot.storage.binance_cursor(PID) is None and bot.binance_poller._traders == set()


def test_notify_binance_only_goes_to_allowed_chats(tmp_path):
    bot = binance_bot(tmp_path)
    bot.storage.track_binance(ALLOWED, PID, "a")
    bot.storage.track_binance(OTHER, PID, "b")
    bot._send = AsyncMock()
    t = {"symbol": "BTCUSDT", "base": "BTC", "side": "BUY", "position_side": "LONG", "type": "LIMIT",
         "qty": Decimal(1), "price": Decimal(1), "pnl": Decimal(0), "time": NOW, "delay": 3,
         "missed": False, "more": False}
    asyncio.run(bot.notify_binance(PID, [t]))
    assert [c.args[0] for c in bot._send.await_args_list] == [ALLOWED]


def test_delay_command(tmp_path):
    bot = binance_bot(tmp_path)
    with patch("tracker.bot.latency_summary", return_value=None):
        assert "No Binance trades seen yet" in run(bot, bot.cmd_binance_delay)
    with patch("tracker.bot.latency_summary", return_value={"count": 4, "median": 9.0, "p90": 21.0, "max": 40.0}):
        text = run(bot, bot.cmd_binance_delay)
    assert "Typical <b>9s</b>" in text and "within <b>21s</b>" in text


# ---- open positions ---------------------------------------------------------------------

from tracker.binance import rebuild_positions, shown_positions  # noqa: E402
from tracker.formatting import format_binance_positions  # noqa: E402


def closed(symbol, side, closed_ms, status="All Closed", opened=1, avg="100"):
    return {"symbol": symbol, "side": side, "status": status, "opened": opened, "closed": closed_ms,
            "avgCost": avg, "maxOpenInterest": 1, "closedVolume": 1}


def by_coin(positions):
    return {(p["base"], p["long"]): p for p in positions}


def test_open_long_is_added_up_from_trades_since_the_last_one_ended():
    trades = [
        trade(100, qty="5", price="60000"),  # belongs to a position that ended at 150
        trade(160, qty="1", price="70000"),
        trade(170, qty="3", price="74000"),
        trade(180, side="SELL", qty="2", price="75000"),  # a partial close keeps the entry price
    ]
    btc = by_coin(rebuild_positions(trades, [closed("BTCUSDT", "Long", 150)]))[("BTC", True)]
    assert btc["qty"] == 2 and btc["entry"] == 73000 and btc["opened"] == 160


def test_fully_closed_and_reopened_short():
    trades = [trade(1, side="SELL", pos="SHORT", qty="2"), trade(2, side="BUY", pos="SHORT", qty="2"),
              trade(3, side="SELL", pos="SHORT", qty="4", price="50")]
    eth = rebuild_positions(trades, [])
    assert [(p["long"], p["qty"], p["entry"], p["opened"]) for p in eth] == [(False, 4, 50, 3)]


def test_one_way_mode_flips_from_long_to_short():
    trades = [trade(1, pos="BOTH", qty="3", price="10"), trade(2, side="SELL", pos="BOTH", qty="5", price="12")]
    (p,) = rebuild_positions(trades, [])
    assert not p["long"] and p["qty"] == 2 and p["entry"] == 12


def test_position_older_than_the_trades_read_is_listed_with_an_unknown_size():
    # Closing more than the trades opened means it started before them, so the sum is wrong.
    trades = [trade(5, side="SELL", qty="4")]
    history = [closed("BTCUSDT", "Long", None, status="Partially Closed", opened=1, avg="65000")]
    (p,) = rebuild_positions(trades, history)
    assert p["qty"] is None and p["entry"] == 65000 and p["partly_closed"]
    assert rebuild_positions(trades, []) == []  # without the history entry there's nothing to say


def test_nothing_open_when_everything_closed():
    trades = [trade(1, qty="2"), trade(2, side="SELL", qty="2")]
    assert rebuild_positions(trades, [closed("BTCUSDT", "Long", 2)]) == []


def test_resting_limit_placed_before_last_close_still_rebuilds_open_position():
    # Limit order placed at t=100, previous short closed at t=150, limit order filled at t=200.
    resting = dict(trade(200, side="SELL", pos="SHORT", qty="4", price="50", kind="LIMIT"), orderTime=100)
    (p,) = rebuild_positions([resting], [closed("BTCUSDT", "Short", 150)])
    assert not p["long"] and p["qty"] == 4 and p["entry"] == 50 and p["opened"] == 200


def test_shown_positions_keep_mark_and_pnl():
    raw = [{"symbol": "ETHUSDT", "positionAmount": "-9.755", "entryPrice": "2053.01", "markPrice": "1811.2",
            "unrealizedProfit": "2358.81", "leverage": 5, "positionSide": "SHORT"},
           {"symbol": "XRPUSDT", "positionAmount": "0", "entryPrice": "0", "positionSide": "LONG"}]
    (p,) = shown_positions(raw)
    assert not p["long"] and p["qty"] == Decimal("9.755") and p["mark"] == Decimal("1811.2")


def test_positions_message():
    rebuilt = rebuild_positions([trade(NOW - 3 * 3600_000, qty="2", price="70000")], [])
    text = format_binance_positions("熬鹰资本", PID, rebuilt, {"shown": False, "cut_off": True}, NOW)[0]
    assert "🟢 <b>Long 2 BTC</b> · <b>$140,000</b> at entry" in text
    assert "Entry <b>70,000</b> · opened 3 h ago" in text
    assert "hides positions" in text and "some sizes may be off" in text
    shown = shown_positions([{"symbol": "ETHUSDT", "positionAmount": "-1", "entryPrice": "2000",
                              "markPrice": "1800", "unrealizedProfit": "200", "leverage": 5, "positionSide": "SHORT"}])
    text = format_binance_positions("x", PID, shown, {"shown": True, "cut_off": False}, NOW)[0]
    assert "🔴 <b>Short 1 ETH</b> · <b>$1,800</b> · 5x" in text and "🟢 PnL <b>+200</b>" in text
    assert "hides" not in text
    assert "No open positions" in format_binance_positions("x", PID, [], {"shown": True, "cut_off": False}, NOW)[0]


def test_positions_command(tmp_path):
    bot = binance_bot(tmp_path)
    assert handles(bot, ALLOWED, "/binance_positions") and not handles(bot, OTHER, "/binance_positions")
    assert "No Binance traders tracked" in run(bot, bot.cmd_binance_positions)
    bot.storage.track_binance(ALLOWED, PID, "eagle")
    with patch("tracker.bot.load_positions", AsyncMock(return_value=([], {"shown": False, "cut_off": False}))) as load:
        assert "No open positions" in run(bot, bot.cmd_binance_positions, "EAGLE")
    load.assert_awaited_once()
    assert load.await_args.args == (bot.binance, PID, False)
    assert callable(load.await_args.kwargs.get("on_progress"))
    assert "matches" in run(bot, bot.cmd_binance_positions, "nobody")
    bot._binance_pos_cache.clear()
    with patch("tracker.bot.load_positions", AsyncMock(side_effect=BinanceError("busy"))):
        assert "Couldn't load positions for eagle" in run(bot, bot.cmd_binance_positions)


def test_positions_command_deduplicates_concurrent_requests_and_caches(tmp_path):
    bot = binance_bot(tmp_path)
    bot.storage.track_binance(ALLOWED, PID, "eagle")
    status_a = SimpleNamespace(edit_text=AsyncMock(), delete=AsyncMock())
    status_b = SimpleNamespace(edit_text=AsyncMock(), delete=AsyncMock())
    bot._reply = AsyncMock(side_effect=[status_a, status_b, None, None, None, None])

    started = asyncio.Event()
    release = asyncio.Event()
    calls = 0

    async def fake_load(client, pid, show, on_progress=None, storage=None):
        nonlocal calls
        calls += 1
        if on_progress:
            await on_progress("reading position history")
        started.set()
        await release.wait()
        if on_progress:
            await on_progress("reading trades (page 3/12)")
        return [], {"shown": False, "cut_off": False}

    async def go():
        u = SimpleNamespace(effective_chat=SimpleNamespace(id=ALLOWED))
        ctx = SimpleNamespace(args=["eagle"])
        with patch("tracker.bot.load_positions", fake_load):
            t1 = asyncio.create_task(bot.cmd_binance_positions(u, ctx))
            await started.wait()
            t2 = asyncio.create_task(bot.cmd_binance_positions(u, ctx))
            await asyncio.sleep(0.02)
            release.set()
            await asyncio.gather(t1, t2)
            # Third request within TTL hits the cache without calling load_positions again.
            await bot.cmd_binance_positions(u, ctx)

    asyncio.run(go())
    assert calls == 1
    assert bot.binance.detail.await_count == 1
    assert any("reading trades (page 3/12)" in c.args[0] for c in status_a.edit_text.await_args_list)
    assert any("reading position history" in c.args[0] for c in status_b.edit_text.await_args_list)
    assert any("reading trades (page 3/12)" in c.args[0] for c in status_b.edit_text.await_args_list)
    status_a.delete.assert_awaited_once()
    status_b.delete.assert_awaited_once()


def test_binance_client_paces_concurrent_requests():
    import time
    from contextlib import asynccontextmanager

    starts = []

    class FakeResp:
        def raise_for_status(self):
            pass

        async def json(self, content_type=None):
            return {"code": "000000", "data": {"ok": True}}

    class FakeSession:
        @asynccontextmanager
        async def request(self, method, url, json=None):
            starts.append(time.monotonic())
            yield FakeResp()

    async def go():
        client = binance.BinanceClient(min_gap=0.05)
        client._session = FakeSession()
        await asyncio.gather(
            client._request("GET", "/a"),
            client._request("GET", "/b"),
            client._request("GET", "/c"),
        )

    asyncio.run(go())
    assert len(starts) == 3
    assert starts[1] - starts[0] >= 0.04
    assert starts[2] - starts[1] >= 0.04


def test_positions_command_shows_progress_and_cleans_up_status(tmp_path):
    from telegram.ext import CommandHandler

    bot = binance_bot(tmp_path)
    bp_handlers = [h for h in bot.app.handlers[0] if isinstance(h, CommandHandler) and "binance_positions" in h.commands]
    assert len(bp_handlers) == 1 and bp_handlers[0].block is False

    status_msg = SimpleNamespace(edit_text=AsyncMock(), delete=AsyncMock())
    bot._reply = AsyncMock(return_value=status_msg)
    bot.storage.track_binance(ALLOWED, PID, "eagle")

    async def fake_load(client, pid, show, on_progress=None, storage=None):
        assert on_progress is not None
        await on_progress("reading position history")
        await on_progress("reading trades (page 5/30)")
        return [], {"shown": False, "cut_off": False}

    with patch("tracker.bot.load_positions", fake_load):
        run(bot, bot.cmd_binance_positions, "eagle")

    replies = [c.args[1] for c in bot._reply.await_args_list]
    assert replies[0].startswith("⏳ Loading Binance positions for <b>eagle</b>")
    assert "No open positions" in replies[-1]
    edits = [c.args[0] for c in status_msg.edit_text.await_args_list]
    assert any("reading position history" in e for e in edits)
    assert any("reading trades (page 5/30)" in e for e in edits)
    status_msg.delete.assert_awaited_once()


def test_load_positions_reports_progress_for_hidden_positions():
    steps = []

    async def on_progress(step):
        steps.append(step)

    client = SimpleNamespace(
        position_history=AsyncMock(return_value=[]),
        trades=AsyncMock(return_value=[]),
    )
    asyncio.run(binance.load_positions(client, PID, False, on_progress=on_progress))
    assert steps == ["reading position history", f"reading trades (page 1/{binance.REBUILD_MAX_PAGES})"]
    assert client.trades.await_args.kwargs["page_size"] == binance.REBUILD_PAGE_SIZE == 50


def test_load_positions_uses_persistent_snapshot_for_incremental_sync(tmp_path):
    storage = Storage(str(tmp_path / "t.db"))
    hour = 3600 * 1000
    t0 = NOW

    # Cold backfill: 60 trades (2 pages of 50) + 50 closed history rows (page 1 full, page 2 short).
    old_history = [
        dict(closed("ETHUSDT", "Long", t0 - 10 * hour - i * 1000, opened=t0 - 11 * hour - i * 1000),
             positionId=f"p{i}", updateTime=t0 - 10 * hour - i * 1000)
        for i in range(55)
    ]
    # 59 earlier closed ETH trades + 1 open BTC long trade of 1 BTC @ 70,000.
    old_trades = [trade(t0 - 2 * hour, symbol="BTCUSDT", side="BUY", pos="LONG", qty="1", price="70000")]
    old_trades += [
        trade(t0 - 12 * hour - i * 1000, symbol="ETHUSDT", side="BUY", pos="LONG", qty="1", price="3000")
        for i in range(59)
    ]

    trade_calls = []
    hist_calls = []

    class SnapshotClient:
        def __init__(self, all_trades, all_history):
            self.all_trades = list(all_trades)
            self.all_history = list(all_history)

        async def position_history(self, pid, page=1):
            hist_calls.append(page)
            size = binance.HISTORY_PAGE_SIZE
            return self.all_history[(page - 1) * size: page * size]

        async def trades(self, pid, start_ms, end_ms, page=1, page_size=binance.PAGE_SIZE):
            trade_calls.append((start_ms, end_ms, page, page_size))
            window = [t for t in self.all_trades if start_ms <= t["orderUpdateTime"] <= end_ms]
            return window[(page - 1) * page_size: page * page_size]

    client = SnapshotClient(old_trades, old_history)
    with patch.object(binance, "now_ms", return_value=t0):
        pos1, how1 = asyncio.run(binance.load_positions(client, PID, False, storage=storage))
    assert [(p["base"], p["qty"], p["entry"]) for p in pos1] == [("BTC", Decimal(1), Decimal(70000))]
    assert not how1["cut_off"]
    assert hist_calls == [1, 2]
    assert [c[2] for c in trade_calls] == [1, 2]

    # One hour later: 1 new trade adds 3 BTC @ 74,000; position history unchanged.
    client.all_trades.insert(0, trade(t0 + 30 * 60_000, symbol="BTCUSDT", side="BUY", pos="LONG", qty="3", price="74000"))
    trade_calls.clear()
    hist_calls.clear()
    steps = []

    async def on_progress(step):
        steps.append(step)

    t1 = t0 + hour
    with patch.object(binance, "now_ms", return_value=t1):
        pos2, how2 = asyncio.run(binance.load_positions(client, PID, False, on_progress=on_progress, storage=storage))

    # Warm sync only hit 1 history page (stopped because nothing changed) and 1 trade page starting near t0!
    assert hist_calls == [1]
    assert len(trade_calls) == 1 and trade_calls[0][0] == t0 - binance.SNAPSHOT_OVERLAP_MS
    assert "checking new trades since snapshot" in steps
    assert [(p["base"], p["qty"], p["entry"]) for p in pos2] == [("BTC", Decimal(4), Decimal(73000))]
    assert not how2["cut_off"]


def test_poller_feeds_existing_snapshot_only_when_continuous(tmp_path):
    poller, client, storage, _ = make_poller(tmp_path, [])
    t0 = NOW
    storage.set_binance_sync_state(PID, synced_ms=t0, oldest_ms=t0 - 10_000, cut_off=False)

    # Continuous poll: 1 trade since t0 (short page < PAGE_SIZE) -> saved AND synced_ms advances.
    client.list = [trade(t0 + 5_000, symbol="BTCUSDT", qty="2", price="65000")]
    poll(poller, t0 + 15_000)
    assert storage.binance_sync_state(PID)["synced_ms"] == t0 + 15_000
    assert len(storage.binance_trades(PID)) == 1

    # Simulated downtime gap: reset poller (cold `seen`) with 20 brand-new trades all newer than synced_ms.
    prev_sync = storage.binance_sync_state(PID)["synced_ms"]
    gap_trades = [trade(prev_sync + 60_000 + i * 1000, symbol="ETHUSDT", qty="1", price="3000") for i in range(20)]
    client.list = list(reversed(gap_trades))
    restarted = BinancePoller(client, poller._notify, storage, 15, latency_path=poller._latency_path)
    poll(restarted, prev_sync + 120_000)
    # Trades are upserted, but synced_ms must NOT skip over the potential gap before oldest fetched trade.
    assert storage.binance_sync_state(PID)["synced_ms"] == prev_sync


def test_warm_snapshot_gap_over_cap_resets_cache_and_marks_cut_off(tmp_path):
    storage = Storage(str(tmp_path / "t.db"))
    t0 = NOW
    old = trade(t0 - 10_000, symbol="DOGEUSDT", qty="100", price="0.2")
    storage.replace_binance_trades(PID, [old])
    storage.set_binance_sync_state(PID, synced_ms=t0, oldest_ms=t0 - 10_000, cut_off=False)

    # Simulate >600 trades since t0 (12 full pages of 50 = 600 BTC trades).
    flood = [trade(t0 + 1000 + i * 10, symbol="BTCUSDT", qty="1", price="50000") for i in range(600)]
    flood.reverse()

    class FloodClient:
        async def position_history(self, pid, page=1):
            return []

        async def trades(self, pid, start_ms, end_ms, page=1, page_size=binance.PAGE_SIZE):
            return flood[(page - 1) * page_size: page * page_size]

    with patch.object(binance, "now_ms", return_value=t0 + 20_000):
        pos, how = asyncio.run(binance.load_positions(FloodClient(), PID, False, storage=storage))
    assert how["cut_off"] is True
    # Old pre-gap DOGE trade was replaced so we don't mix stale pre-gap data with post-gap trades.
    assert {p["base"] for p in pos} == {"BTC"}


def test_untrack_binance_clears_position_snapshot(tmp_path):
    bot = binance_bot(tmp_path, [{"nickname": "eagle", "leadPortfolioId": PID}])
    bot.storage.track_binance(ALLOWED, PID, "eagle")
    bot.storage.replace_binance_trades(PID, [trade(NOW)])
    bot.storage.set_binance_sync_state(PID, NOW, NOW, False)
    run(bot, bot.cmd_untrack_binance, "eagle")
    assert bot.storage.binance_sync_state(PID) is None
    assert bot.storage.binance_trades(PID) == []
