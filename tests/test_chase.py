"""Live chase-order cards: in-place editing, blink suppression, chat interruption and rolling window."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telegram.error import BadRequest

from tests.test_bot import ALLOWED, WALLET, make_bot
from tests.test_engine import full_order, stop_loss
from tracker.bot import LIVE_CARD_WINDOW
from tracker.engine import OrderEvent


def ev(kind, oid, sz, px, side="A", coin="xyz:ANT", **extra):
    o = full_order(oid, coin=coin, side=side, sz=sz, origSz=sz, limitPx=px, **extra)
    status = "open" if kind == "new" else kind
    return OrderEvent(kind, status, o, o)


def fill(tid, oid, sz, px, side="A", dir_="Open Short", coin="xyz:ANT"):
    return {"coin": coin, "px": px, "sz": sz, "side": side, "time": tid, "startPosition": "0",
            "dir": dir_, "closedPnl": "0", "hash": "0x", "oid": oid, "crossed": True,
            "fee": "0", "tid": tid, "feeToken": "USDC"}


def setup_bot(tmp_path):
    bot = make_bot(tmp_path)
    bot.storage.track(ALLOWED, WALLET, "solanadoomer")
    next_id = [10]
    sent_msgs = []
    edited_msgs = []

    async def fake_send(chat_id, text, attempts=3, reply_markup=None):
        msg_id = next_id[0]
        next_id[0] += 1
        sent_msgs.append((chat_id, msg_id, text))
        bot._note_message(chat_id, msg_id)
        return SimpleNamespace(message_id=msg_id)

    async def fake_edit(chat_id, message_id, text, attempts=3):
        edited_msgs.append((chat_id, message_id, text))
        return True

    bot._send = fake_send
    bot._edit_message = fake_edit
    return bot, sent_msgs, edited_msgs


def test_chase_sequence_collapses_into_one_live_edited_message(tmp_path):
    bot, sent, edited = setup_bot(tmp_path)

    async def go():
        # Batch 1: cancel old resting limit and replace at new price
        await bot.notify(WALLET, [], [ev("canceled", 1, "142.03", "117.76"), ev("new", 2, "94.71", "117.83")])
        # Batch 2: fill + cancel resting limit
        await bot.notify(WALLET, [fill(1, 1, "94.71", "117.76")], [ev("canceled", 2, "94.71", "117.83")])
        # Batch 3: new resting limit
        await bot.notify(WALLET, [], [ev("new", 3, "142.04", "117.92")])
        # Batch 4: partial fill + cancel + same-batch blink (new+canceled same oid=4)
        await bot.notify(
            WALLET,
            [fill(2, 3, "44.09", "117.919")],
            [ev("canceled", 3, "142.04", "117.92"), ev("new", 4, "99.07", "117.87"), ev("canceled", 4, "99.07", "117.87")],
        )
        # Batch 5: blink (oid=5) + active resting limit (oid=6)
        await bot.notify(
            WALLET,
            [],
            [ev("new", 5, "97.95", "117.86"), ev("canceled", 5, "97.95", "117.86"), ev("new", 6, "97.95", "117.86")],
        )

    asyncio.run(go())

    # Only ONE message sent; the 4 follow-up batches edited that same message in place.
    assert len(sent) == 1 and sent[0][1] == 10
    assert len(edited) == 4 and all(mid == 10 for _, mid, _ in edited)

    assert "🔄 Chasing <b>xyz:ANT</b>" in sent[0][2]
    assert "94.71 xyz:ANT" in sent[0][2] and "repriced 1×" in sent[0][2]

    # After batch 2 (no resting order left): header says "Chase", shows fill and canceled note
    assert "🔄 Chase <b>xyz:ANT</b>" in edited[0][2]
    assert "Open Short 94.71 xyz:ANT" in edited[0][2]
    assert "Limit order canceled" in edited[0][2]

    # Final state after batch 5: merged fills (94.71 + 44.09 = 138.8) + current resting order + 5x reprices
    final = edited[-1][2]
    assert "🔄 Chasing <b>xyz:ANT</b>" in final
    assert "Open Short 138.8 xyz:ANT" in final
    assert "Sell 97.95 xyz:ANT" in final and "117.86" in final
    assert "repriced 5×" in final
    assert "142.03" not in final and "99.07" not in final


def test_fresh_message_sent_when_someone_else_messages_in_chat(tmp_path):
    bot, sent, edited = setup_bot(tmp_path)

    async def go():
        await bot.notify(WALLET, [], [ev("new", 1, "10", "100")])
        # Someone else sends a message (message_id=11) in the chat.
        user_update = SimpleNamespace(
            effective_chat=SimpleNamespace(id=ALLOWED),
            effective_message=SimpleNamespace(message_id=11),
        )
        await bot._on_chat_message(user_update, None)
        # Next wallet update must start a fresh message, not edit message 10.
        await bot.notify(WALLET, [fill(1, 1, "10", "100")], [])
        # Follow-up right after with nobody talking DOES edit the new message (11 -> sent as 11/12).
        await bot.notify(WALLET, [fill(2, 2, "5", "101")], [])

    asyncio.run(go())
    assert len(sent) == 2
    assert len(edited) == 1 and edited[0][1] == sent[1][1]
    assert "Open Short 15 xyz:ANT" in edited[0][2]


def test_rolling_window_keeps_editing_while_active_then_starts_fresh(tmp_path):
    bot, sent, edited = setup_bot(tmp_path)
    clock = [1000.0]

    async def go():
        with patch("tracker.bot.time.monotonic", side_effect=lambda: clock[0]):
            await bot.notify(WALLET, [fill(1, 1, "5", "100")], [])
            clock[0] += LIVE_CARD_WINDOW - 30  # within window -> edits & rolls timer
            await bot.notify(WALLET, [fill(2, 2, "5", "100")], [])
            clock[0] += LIVE_CARD_WINDOW - 30  # past original start, but within rolling window -> still edits
            await bot.notify(WALLET, [fill(3, 3, "5", "100")], [])
            clock[0] += LIVE_CARD_WINDOW + 10  # idle past rolling window -> fresh message
            await bot.notify(WALLET, [fill(4, 4, "5", "100")], [])

    asyncio.run(go())
    assert len(sent) == 2
    assert len(edited) == 2 and all(mid == sent[0][1] for _, mid, _ in edited)
    assert "Open Short 15 xyz:ANT" in edited[-1][2]
    assert "🔄" not in edited[-1][2]  # pure fills with no reprices aren't mislabelled as a chase
    assert "Open Short 5 xyz:ANT" in sent[1][2]


def test_plain_limit_blink_is_suppressed_but_trigger_order_is_kept(tmp_path):
    bot, sent, _ = setup_bot(tmp_path)

    async def go():
        # Plain limit placed and canceled in the same batch with no fills -> silent
        await bot.notify(WALLET, [], [ev("new", 1, "10", "100"), ev("canceled", 1, "10", "100")])
        assert sent == []
        # Stop loss placed and canceled in the same batch -> still reported
        sl = stop_loss(2)
        await bot.notify(WALLET, [], [OrderEvent("new", "open", sl, sl), OrderEvent("canceled", "canceled", sl, sl)])

    asyncio.run(go())
    assert len(sent) == 1
    assert "New Stop loss" in sent[0][2] and "Canceled Stop loss" in sent[0][2]


def test_partial_and_full_fills_update_resting_limit_on_card(tmp_path):
    bot, sent, edited = setup_bot(tmp_path)

    async def go():
        await bot.notify(WALLET, [], [ev("new", 10, "100", "50")])
        await bot.notify(WALLET, [fill(1, 10, "40", "50")], [])
        await bot.notify(WALLET, [fill(2, 10, "60", "50")], [])

    asyncio.run(go())
    assert len(sent) == 1 and len(edited) == 2
    # After 40 filled: 60 left resting on the card
    assert "Open Short 40 xyz:ANT" in edited[0][2] and "Sell 60 xyz:ANT" in edited[0][2]
    # After remaining 60 filled: total 100 filled, resting order removed
    assert "Open Short 100 xyz:ANT" in edited[1][2] and "Orders" not in edited[1][2]


def test_failed_edit_falls_back_to_sending_fresh_message(tmp_path):
    bot, sent, _ = setup_bot(tmp_path)
    bot._edit_message = AsyncMock(return_value=False)

    async def go():
        await bot.notify(WALLET, [fill(1, 1, "5", "100")], [])
        await bot.notify(WALLET, [fill(2, 2, "7", "100")], [])

    asyncio.run(go())
    assert len(sent) == 2
    assert "Open Short 5 xyz:ANT" in sent[0][2]
    assert "Open Short 7 xyz:ANT" in sent[1][2]


def test_edit_message_treats_not_modified_as_success(tmp_path):
    bot = make_bot(tmp_path)
    edit = AsyncMock(side_effect=BadRequest("Message is not modified"))
    with patch.object(type(bot.app.bot), "edit_message_text", edit):
        assert asyncio.run(bot._edit_message(ALLOWED, 10, "same")) is True
    edit_missing = AsyncMock(side_effect=BadRequest("Message to edit not found"))
    with patch.object(type(bot.app.bot), "edit_message_text", edit_missing):
        assert asyncio.run(bot._edit_message(ALLOWED, 10, "hi")) is False
