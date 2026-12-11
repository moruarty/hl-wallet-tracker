# Hyperliquid wallet tracker (Telegram bot)

Written in Rust (`hl-tracker` + `hl-tracker-monitor`), compiled in GitHub Actions for Linux `x86_64`, and deployed to the VM as prebuilt binaries (no compiling on the VM).

## Deploy changes (quick reference)

Run these in Git Bash from the project folder.

**1. Commit your changes:**

```bash
git add -A
```

```bash
git commit -m "Describe your change"
```

**2. Push, build in GitHub Actions, and deploy to the VM:**

```bash
bash deploy/sync.sh
```

That one command pushes `main` to GitHub, waits for GitHub Actions to run `cargo test` and build the Linux release binaries, downloads the prebuilt binaries onto the VM atomically, updates the systemd units, and restarts the bot (preserving `.env` and `data/tracker.db`). It stops if you have uncommitted changes, and prints the logs if the bot doesn't come back up.

Only one copy of the bot can use a token at a time, so stop any local copy first with `Ctrl+C`.

**To push to GitHub without deploying:**

```bash
git push origin main
```

**To stop or start the bot by hand,** connect to the VM:

```bash
gcloud compute ssh hl-tracker --zone=us-central1-a
```

Then run whichever you need there:

```bash
sudo systemctl restart hl-tracker
```

```bash
sudo systemctl disable --now hl-tracker
```

```bash
sudo systemctl enable --now hl-tracker
```

`disable --now` stops the bot and keeps it off after a reboot, which is what you want while testing locally.
`enable --now` turns it back on. `restart` is also what you need after editing the VM's `.env` with
`sudo nano /opt/hl-wallet-tracker/.env`, because `.env` isn't in Git and `sync.sh` doesn't touch it.

**To check it's healthy,** on the VM:

```bash
sudo journalctl -u hl-tracker -n 30 --no-pager
```

**Downtime alerts:** a monitor on the VM checks the bot every minute and posts to `DISCORD_WEBHOOK_URL` from
the VM's `.env` if it's down for two checks in a row, if it's still down each hour after that, if it crashes
and restarts, and when it recovers. It also warns once a day while the VM's disk is over 80% full, and says
when it's back under 75%. `disable --now` counts as turning it off on purpose, so that doesn't alert,
but a plain `systemctl stop` does. Running on the same VM, it can't report the whole VM being down, and it
checks that the process is running rather than that messages are getting through. To send a test message, on
the VM:

```bash
cd /opt/hl-wallet-tracker && sudo -u hltracker /opt/hl-wallet-tracker/bin/hl-tracker-monitor --test
```

**To test before deploying,** on your machine:

```bash
cargo test
```

```bash
cargo run --bin hl-tracker
```

The second one runs the bot locally, so turn the VM's copy off first with `disable --now`, or it will conflict.

## About

A Telegram bot that watches Hyperliquid wallets and posts:

- **Orders**: new, canceled, triggered and rejected orders, labelled as limit, reduce-only limit,
  take profit or stop loss (market/limit, with trigger price).
- **Fills**: every fill, with direction (Open Long, Close Short, ...), average price, notional,
  and closed PnL. Liquidations are flagged.

Events are **batched every 5 seconds** (configurable): one message per wallet per batch, and fills of
the same coin and direction are merged into one line, so a burst of orders or partial fills doesn't spam the chat.
A market order shows only as its fill. IOC and post-only orders rejected on arrival are hidden, because
they never rested on the book.

**Live chase updates:** while a wallet has an active chase (even across multiple coins at once) and no
other message has been posted in the chat, the bot keeps editing its latest message for that wallet in place
for as long as the chase continues — accumulating fills per coin, labelling repriced activity as
`🔄 Chasing` / `🔄 Chase`, and keeping only the current resting limit order(s) with a reprice count. Plain
limit orders placed and canceled within the same 5-second batch without filling are suppressed. Active chase
state is stored in SQLite so if someone messages in the chat (or the bot restarts), the fresh message still
carries the chase label, reprice count, and cumulative `Chase total`; once the chased order finishes filling
or is canceled without replacement, it auto-clears from SQLite after a 3-minute grace window.

**Scaled orders:** 3 or more similar limit orders in a list become one line with the size-weighted
average price, price range and total size. A **Show all orders** button sends the full list. Orders are
similar if they share a coin, side and type, and each batch is grouped on its own, so a scale spanning two
batches shows as two lines. TP/SL and other trigger orders are always listed one by one. Buttons stop
working after a restart, or once 200 newer lists have been saved; `/orders` gives a fresh list.

Wallet names and addresses link to the wallet's [Hypurrscan](https://hypurrscan.io) page.

Access is gated by chat ID: commands only work in chats listed in `ALLOWED_CHAT_IDS`.

## Commands

| Command | What it does |
|---|---|
| `/track <wallet> [label]` | Track a wallet in this chat. Running it again with a new label renames it. |
| `/untrack <wallet or label>` | Stop tracking in this chat. |
| `/listwallets` | Wallets tracked in this chat. |
| `/orders [wallet or label]` | Current open orders (all tracked wallets if no argument). |
| `/positions [wallet or label]` | Current perp positions with entry, mark, value, PnL and liquidation price. |
| `/track_binance <name, ID or link> [label]` | Track a Binance copy-trading lead trader by exact name, portfolio ID or profile link. |
| `/untrack_binance <ID or label>` | Stop tracking a Binance trader in this chat. |
| `/binance_positions [ID or label]` | A Binance trader's open positions: as shown by the trader, or rebuilt from their trades when they hide them. |
| `/binance_delay` | How long Binance trades take to reach the bot: typical, 9 in 10, and slowest. |
| `/mute <wallet or label> <ticker>` | Mute live alerts for a ticker from one tracked wallet or Binance trader (run `/mute` alone to list muted tickers). |
| `/unmute <wallet or label> <ticker>` | Bring back live alerts for a previously muted ticker. |
| `/filter [amount\|off]` | Hide live alerts smaller than a USD notional in this chat (e.g. `/filter 1000`, `/filter off`, or `/filter` to view). |
| `/chatid` | Shows the chat's ID. Works in any chat so you can set up `ALLOWED_CHAT_IDS`. |
| `/help` | Command list. |

Each chat has its own wallet list and labels. If two chats track the same wallet, both get the updates.

## How it works

- One Hyperliquid websocket per wallet, subscribed to `orderUpdates` and `userFills`
  ([docs](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions)).
  A ping goes out every 30 s, and a connection that goes quiet is replaced, with backoff.
- Order type details (TP/SL, trigger price, reduce-only) aren't in the websocket payload, so each order
  is looked up once with `orderStatus`, which also works after the order has closed.
- On connect, existing open orders and the fill snapshot are loaded silently, so you aren't flooded
  with history. After a reconnect, fills, new orders and cancels from the gap are reported.
- Tracked wallets are stored in SQLite (`data/tracker.db`).

**Binance lead traders**

- Binance has no official API for following other traders, so `src/binance.rs` uses the undocumented
  endpoints behind binance.com's copy-trading pages. They can change or be blocked without warning.
- Each trader's completed trades are checked every 15 s (`BINANCE_POLL_SECONDS`), one trader at a time,
  because bursts of requests get a "system busy" reply. The bot tracks up to 20 traders.
- Only completed trades are public: pending orders and TP/SL aren't, and open positions only when the trader
  shows them. Each alert says how long after the trade it was seen; every delay is also written to
  `data/binance_latency.csv`, and `/binance_delay` summarises them.
- `/binance_positions` uses the trader's own position list when they show it. Most hide it, so the bot rebuilds
  it: Binance's position history says when each coin's last position fully closed, and the trades since
  then add up to what's open now. This matched traders who show their positions exactly. The first rebuild reads
  the last 30 days of trades (up to 600) and saves a snapshot in SQLite (`data/tracker.db`); later checks only
  fetch new trades since the snapshot (and the background poller keeps it up to date as trades arrive). A position
  opened before the oldest cached trade shows with an unknown size if it's been partly closed, and not at all if
  it hasn't. Values are at the entry price, since mark prices aren't available for hidden positions.
- Trades made while the bot was offline (up to a day back) are reported after a restart, marked as such.
- Binance's official API refuses US addresses, including a US-region VM. The copy-trading endpoints
  worked from one when this was written, but that could change.

**Limits**

- Hyperliquid allows 10 unique users in websocket subscriptions per IP, so the bot tracks up to
  **10 wallets per server**, however many people use it. Going beyond this needs a polling fallback
  or more IPs.
- The bot is built for normal wallets. A market maker works, but it produces several long messages per
  batch and can hit Hyperliquid's REST rate limit, which leaves some orders without a type label.
- `/orders` covers the main perp dex, spot and the `xyz` HIP-3 dex (see `OPEN_ORDER_DEXES` in
  `src/hyperliquid.rs`). Open orders on other HIP-3 dexes aren't listed, although their live order
  events and fills are reported.
- `/positions` covers perps on the main dex and `xyz`. Spot balances and other HIP-3 dexes aren't included.

## Project layout

```
src/
  main.rs         entry point (hl-tracker)
  lib.rs          library module root
  config.rs       .env loading
  telegram.rs     async Telegram Bot API client
  bot.rs          Telegram commands, live chase cards, and notifications
  engine.rs       per-wallet state, event detection, 5 s batching
  hyperliquid.rs  websocket + info API clients
  formatting.rs   message formatting, fill merging, scaled orders, chase cards
  storage.rs      SQLite storage (bundled libsqlite3)
  binance.rs      Binance copy-trading lead traders: client, poller, position snapshots
  monitor_core.rs Discord downtime + disk check logic
  bin/monitor.rs  Discord monitor entry point (hl-tracker-monitor)
.github/workflows/build.yml  GitHub Actions Linux release build
deploy/           systemd units and sync.sh
tests/            integration test suite
```

## Ideas for later

- Funding payments and liquidation alerts via the `userEvents` channel
- Filters per wallet (only fills, minimum notional, specific coins)
- More HIP-3 dexes in `/orders` and `/positions`
- Replace the websockets with REST polling to track more than 10 wallets
