//! Turns Hyperliquid fills/orders/positions and Binance trades/positions into Telegram HTML,
//! plus mute/notional filtering and multi-coin live chase cards.

use std::collections::{HashMap, HashSet};
use std::str::FromStr;

use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::{json, Value};

use crate::binance::{
    base_asset, dec_val, direction as binance_direction, BinancePosition, BinanceTrade,
    PositionsMeta, PROFILE_URL_PREFIX,
};
use crate::engine::OrderEvent;

pub const ADDRESS_URL_PREFIX: &str = "https://hypurrscan.io/address/";
pub const TG_LIMIT: usize = 4000;
pub const GROUP_MIN_ORDERS: usize = 3;
pub const LIQ_WARNING_PERCENT: i64 = 5;

#[derive(Debug, Default, Clone)]
pub struct CoinNames {
    spot: HashMap<String, String>,
}

impl CoinNames {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn load_spot_meta(&mut self, meta: &Value) {
        let mut tokens: HashMap<i64, String> = HashMap::new();
        if let Some(arr) = meta.get("tokens").and_then(Value::as_array) {
            for t in arr {
                if let (Some(idx), Some(name)) = (
                    t.get("index").and_then(Value::as_i64),
                    t.get("name").and_then(Value::as_str),
                ) {
                    tokens.insert(idx, name.to_string());
                }
            }
        }
        if let Some(universe) = meta.get("universe").and_then(Value::as_array) {
            for pair in universe {
                let Some(toks) = pair.get("tokens").and_then(Value::as_array) else {
                    continue;
                };
                if toks.len() < 2 {
                    continue;
                }
                let base_idx = toks[0].as_i64().unwrap_or(-1);
                let quote_idx = toks[1].as_i64().unwrap_or(-1);
                let base = tokens
                    .get(&base_idx)
                    .cloned()
                    .unwrap_or_else(|| base_idx.to_string());
                let quote = tokens
                    .get(&quote_idx)
                    .cloned()
                    .unwrap_or_else(|| quote_idx.to_string());
                let label = format!("{base}/{quote}");
                if let Some(idx) = pair.get("index").and_then(Value::as_i64) {
                    self.spot.insert(format!("@{idx}"), label.clone());
                }
                if let Some(name) = pair.get("name").and_then(Value::as_str) {
                    self.spot.insert(name.to_string(), label);
                }
            }
        }
    }

    pub fn resolve<'a>(&'a self, coin: &'a str) -> &'a str {
        self.spot.get(coin).map(String::as_str).unwrap_or(coin)
    }
}

pub fn html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            _ => out.push(ch),
        }
    }
    out
}

pub fn num(mut value: Decimal, places: Option<u32>) -> String {
    if let Some(p) = places {
        value = value.round_dp_with_strategy(p, RoundingStrategy::MidpointNearestEven);
    }
    if value.is_zero() {
        return "0".to_string();
    }
    let s = value.normalize().to_string();
    let (neg, rest) = match s.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, s.as_str()),
    };
    let (int_part, frac_part) = match rest.split_once('.') {
        Some((i, f)) => (i, Some(f)),
        None => (rest, None),
    };
    let mut with_commas = String::with_capacity(int_part.len() + int_part.len() / 3);
    for (idx, ch) in int_part.chars().rev().enumerate() {
        if idx > 0 && idx % 3 == 0 {
            with_commas.push(',');
        }
        with_commas.push(ch);
    }
    let int_formatted: String = with_commas.chars().rev().collect();
    let mut out = String::new();
    if neg {
        out.push('-');
    }
    out.push_str(&int_formatted);
    if let Some(frac) = frac_part {
        if !frac.is_empty() {
            out.push('.');
            out.push_str(frac);
        }
    }
    out
}

pub fn num_str(raw: &str, places: Option<u32>) -> String {
    match Decimal::from_str(raw) {
        Ok(d) => num(d, places),
        Err(_) => raw.to_string(),
    }
}

pub fn price_fmt(value: Decimal) -> String {
    if value.is_zero() {
        return "0".to_string();
    }
    let rounded = value
        .round_sf_with_strategy(6, RoundingStrategy::MidpointNearestEven)
        .unwrap_or(value);
    num(rounded, None)
}

pub fn price_str(raw: &str) -> String {
    match Decimal::from_str(raw) {
        Ok(d) => price_fmt(d),
        Err(_) => raw.to_string(),
    }
}

pub fn short_addr(addr: &str) -> String {
    if addr.len() >= 10 {
        format!("{}…{}", &addr[..6], &addr[addr.len() - 4..])
    } else {
        addr.to_string()
    }
}

pub fn wallet_link(label: &str, address: &str) -> String {
    format!(
        "<a href=\"{ADDRESS_URL_PREFIX}{address}\"><b>{}</b></a>",
        html_escape(label)
    )
}

pub fn binance_link(label: &str, portfolio_id: &str) -> String {
    format!(
        "<a href=\"{PROFILE_URL_PREFIX}{portfolio_id}\"><b>{}</b> · Binance</a>",
        html_escape(label)
    )
}

pub fn trade_icon(direction: &str, is_buy: bool) -> &'static str {
    if direction.starts_with("Open ") || direction.contains(" > ") {
        return if is_buy { "🟢🟢" } else { "🔴🔴" };
    }
    if direction.starts_with("Close ") {
        return if direction.ends_with("Long") {
            "🟢"
        } else {
            "🔴"
        };
    }
    if is_buy {
        "🟢"
    } else {
        "🔴"
    }
}

pub fn humanize_status(status: &str) -> String {
    let mut out = String::with_capacity(status.len() + 4);
    for (i, ch) in status.chars().enumerate() {
        if i > 0 && ch.is_uppercase() {
            out.push(' ');
        }
        for lc in ch.to_lowercase() {
            out.push(lc);
        }
    }
    out
}

pub fn side_word(side: &str) -> &'static str {
    if side == "B" {
        "Buy"
    } else {
        "Sell"
    }
}

fn fill_group_key(f: &Value) -> (String, String, String, bool) {
    let coin = f
        .get("coin")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let side = f
        .get("side")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let dir = f
        .get("dir")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let liq = matches!(f.get("liquidation"), Some(v) if !v.is_null() && v != &Value::Bool(false));
    (coin, side, dir, liq)
}

#[derive(Debug, Clone)]
pub struct AggregatedFill {
    pub coin: String,
    pub dir: String,
    pub side: String,
    pub sz: Decimal,
    pub notional: Decimal,
    pub pnl: Decimal,
    pub count: usize,
    pub liq: bool,
}

pub fn aggregate_fills(fills: &[Value]) -> Vec<AggregatedFill> {
    let mut order: Vec<(String, String, String, bool)> = Vec::new();
    let mut groups: HashMap<(String, String, String, bool), AggregatedFill> = HashMap::new();

    for f in fills {
        let key = fill_group_key(f);
        let sz = f.get("sz").map(dec_val).unwrap_or(Decimal::ZERO);
        let px = f.get("px").map(dec_val).unwrap_or(Decimal::ZERO);
        let pnl = f.get("closedPnl").map(dec_val).unwrap_or(Decimal::ZERO);
        if !groups.contains_key(&key) {
            order.push(key.clone());
            groups.insert(
                key.clone(),
                AggregatedFill {
                    coin: key.0.clone(),
                    side: key.1.clone(),
                    dir: key.2.clone(),
                    sz: Decimal::ZERO,
                    notional: Decimal::ZERO,
                    pnl: Decimal::ZERO,
                    count: 0,
                    liq: key.3,
                },
            );
        }
        let g = groups.get_mut(&key).unwrap();
        g.sz += sz;
        g.notional += sz * px;
        g.pnl += pnl;
        g.count += 1;
    }

    order
        .into_iter()
        .filter_map(|k| groups.remove(&k))
        .collect()
}

fn signed(value: Decimal, places: u32) -> String {
    let prefix = if value > Decimal::ZERO { "+" } else { "" };
    format!("{prefix}{}", num(value, Some(places)))
}

fn format_pnl(value: Decimal) -> String {
    let dot = if value > Decimal::ZERO {
        "🟢"
    } else if value < Decimal::ZERO {
        "🔴"
    } else {
        "⚪"
    };
    let text = if value.abs() >= Decimal::new(1, 2) {
        signed(value, 2)
    } else {
        let prefix = if value > Decimal::ZERO { "+" } else { "" };
        format!("{prefix}{}", price_fmt(value))
    };
    format!("{dot} PnL <b>{text}</b>")
}

pub fn format_fill(g: &AggregatedFill, coin_names: &CoinNames) -> String {
    let avg_px = if !g.sz.is_zero() {
        g.notional / g.sz
    } else {
        Decimal::ZERO
    };
    let mut icon = trade_icon(&g.dir, g.side == "B").to_string();
    if g.liq {
        icon = format!("🔥{icon}");
    }
    let mut head = format!(
        "{icon} <b>{} {} {}</b> @ <b>{}</b>",
        html_escape(&g.dir),
        num(g.sz, None),
        html_escape(coin_names.resolve(&g.coin)),
        price_fmt(avg_px)
    );
    if g.count > 1 {
        head.push_str(&format!(" ({} fills)", g.count));
    }
    let mut details = vec![format!("<b>${}</b>", num(g.notional, Some(2)))];
    if !g.pnl.is_zero() {
        details.push(format_pnl(g.pnl));
    }
    if g.liq {
        details.push("liquidation".to_string());
    }
    format!("{head}\n      {}", details.join(" · "))
}

pub fn order_kind(info: Option<&Value>) -> String {
    let Some(info) = info else {
        return "order".to_string();
    };
    let ot = info
        .get("orderType")
        .and_then(Value::as_str)
        .unwrap_or("Limit");
    let is_trigger = info
        .get("isTrigger")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if is_trigger || ot.contains("Take Profit") || ot.contains("Stop") {
        let reduce_only = info
            .get("reduceOnly")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let is_pos_tpsl = info
            .get("isPositionTpsl")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let closes_position = reduce_only || is_pos_tpsl;
        let mut name = if closes_position && ot.contains("Take Profit") {
            "Take profit".to_string()
        } else if closes_position && ot.contains("Stop") {
            "Stop loss".to_string()
        } else {
            "Trigger".to_string()
        };
        name.push_str(if ot.contains("Market") {
            " (market)"
        } else {
            " (limit)"
        });
        if is_pos_tpsl {
            name.push_str(", position TP/SL");
        }
        return name;
    }
    let mut name = format!("{ot} order");
    if info
        .get("reduceOnly")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        name.push_str(" (reduce-only)");
    }
    name
}

fn order_icon(kind: &str) -> &'static str {
    match kind {
        "new" => "📝 New",
        "canceled" => "❌ Canceled",
        "triggered" => "⚡ Triggered",
        "rejected" => "⛔ Rejected",
        _ => "📝",
    }
}

#[derive(Debug, Clone)]
pub enum OrderItem {
    Single(OrderEvent),
    Group(Vec<OrderEvent>),
}

fn event_size_str(e: &OrderEvent) -> &str {
    if e.kind != "new" {
        if let Some(orig) = e
            .order
            .get("origSz")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            return orig;
        }
    }
    e.order
        .get("sz")
        .and_then(Value::as_str)
        .unwrap_or("0")
}

fn group_key(e: &OrderEvent) -> Option<(String, String, String, String, String)> {
    let is_trigger = e
        .info
        .as_ref()
        .and_then(|i| i.get("isTrigger"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if (e.kind != "new" && e.kind != "canceled") || is_trigger {
        return None;
    }
    Some((
        e.kind.clone(),
        e.status.clone(),
        order_kind(e.info.as_ref()),
        e.coin().to_string(),
        e.side().to_string(),
    ))
}

pub fn group_orders(events: &[OrderEvent]) -> Vec<OrderItem> {
    let mut buckets: HashMap<(String, String, String, String, String), Vec<OrderEvent>> =
        HashMap::new();
    for e in events {
        if let Some(k) = group_key(e) {
            buckets.entry(k).or_default().push(e.clone());
        }
    }
    let mut items = Vec::new();
    let mut placed: HashSet<(String, String, String, String, String)> = HashSet::new();
    for e in events {
        match group_key(e) {
            Some(k) if placed.contains(&k) => continue,
            Some(k) if buckets.get(&k).map(Vec::len).unwrap_or(0) >= GROUP_MIN_ORDERS => {
                placed.insert(k.clone());
                items.push(OrderItem::Group(buckets.remove(&k).unwrap()));
            }
            _ => items.push(OrderItem::Single(e.clone())),
        }
    }
    items
}

pub fn format_group(events: &[OrderEvent], coin_names: &CoinNames) -> String {
    let first = &events[0];
    let sizes: Vec<Decimal> = events
        .iter()
        .map(|e| Decimal::from_str(event_size_str(e)).unwrap_or(Decimal::ZERO))
        .collect();
    let prices: Vec<Decimal> = events
        .iter()
        .map(|e| {
            e.order
                .get("limitPx")
                .map(dec_val)
                .unwrap_or(Decimal::ZERO)
        })
        .collect();
    let total: Decimal = sizes.iter().copied().sum();
    let notional: Decimal = sizes.iter().zip(&prices).map(|(s, p)| *s * *p).sum();
    let avg = if !total.is_zero() {
        notional / total
    } else if !prices.is_empty() {
        prices.iter().copied().sum::<Decimal>() / Decimal::from(prices.len() as u64)
    } else {
        Decimal::ZERO
    };
    let avg_places = prices
        .iter()
        .map(|p| p.normalize().scale())
        .max()
        .unwrap_or(0)
        + 1;
    let min_px = prices.iter().copied().min().unwrap_or(Decimal::ZERO);
    let max_px = prices.iter().copied().max().unwrap_or(Decimal::ZERO);
    let kind = order_kind(first.info.as_ref()).replacen("order", "orders", 1);

    let mut line = format!(
        "{} {} {kind}: <b>{} {} {}</b> · avg <b>{}</b> · range {} – {} · ${}",
        order_icon(&first.kind),
        events.len(),
        side_word(first.side()),
        num(total, None),
        html_escape(coin_names.resolve(first.coin())),
        num(avg, Some(avg_places)),
        num(min_px, None),
        num(max_px, None),
        num(notional, Some(2)),
    );
    if first.status != "open" && first.status != "canceled" {
        line.push_str(&format!(" <i>({})</i>", humanize_status(&first.status)));
    }
    line
}

pub fn format_order(e: &OrderEvent, coin_names: &CoinNames) -> String {
    let sz_raw = event_size_str(e);
    let mut line = format!(
        "{} {}: <b>{} {} {}</b>",
        order_icon(&e.kind),
        order_kind(e.info.as_ref()),
        side_word(e.side()),
        num_str(sz_raw, None),
        html_escape(coin_names.resolve(e.coin())),
    );
    let info = e.info.as_ref();
    let is_trigger = info
        .and_then(|i| i.get("isTrigger"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let trigger_px = info
        .and_then(|i| i.get("triggerPx"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());

    if let (true, Some(tpx)) = (is_trigger, trigger_px) {
        let cond = info
            .and_then(|i| i.get("triggerCondition"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let word = if cond.contains("above") {
            "trigger above"
        } else if cond.contains("below") {
            "trigger below"
        } else {
            "trigger"
        };
        line.push_str(&format!(" · {word} <b>{}</b>", num_str(tpx, None)));
        let ot = info
            .and_then(|i| i.get("orderType"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if ot.contains("Limit") {
            let lpx = e
                .order
                .get("limitPx")
                .and_then(Value::as_str)
                .unwrap_or("0");
            line.push_str(&format!(" · limit <b>{}</b>", num_str(lpx, None)));
        }
    } else {
        let lpx = e
            .order
            .get("limitPx")
            .and_then(Value::as_str)
            .unwrap_or("0");
        let sz_d = Decimal::from_str(sz_raw).unwrap_or(Decimal::ZERO);
        let px_d = Decimal::from_str(lpx).unwrap_or(Decimal::ZERO);
        line.push_str(&format!(
            " @ <b>{}</b> · ${}",
            num_str(lpx, None),
            num(sz_d * px_d, Some(2))
        ));
    }
    if !matches!(
        e.status.as_str(),
        "open" | "canceled" | "triggered" | "rejected"
    ) {
        line.push_str(&format!(" <i>({})</i>", humanize_status(&e.status)));
    }
    line
}

pub fn format_update(
    label: &str,
    address: &str,
    fills: &[Value],
    orders: &[OrderEvent],
    coin_names: &CoinNames,
) -> Vec<String> {
    let mut lines = vec![wallet_link(label, address)];
    let agg = aggregate_fills(fills);
    if !agg.is_empty() {
        lines.push(String::new());
        lines.extend(agg.iter().map(|g| format_fill(g, coin_names)));
    }
    if !orders.is_empty() {
        lines.push(String::new());
        lines.push("<u>Orders</u>".to_string());
        for item in group_orders(orders) {
            let text = match item {
                OrderItem::Group(ev) => format_group(&ev, coin_names),
                OrderItem::Single(ev) => format_order(&ev, coin_names),
            };
            lines.push(text);
        }
    }
    split_message(&lines)
}

pub fn format_order_details(
    label: &str,
    address: &str,
    orders: &[OrderEvent],
    coin_names: &CoinNames,
) -> Vec<String> {
    if !group_orders(orders)
        .iter()
        .any(|i| matches!(i, OrderItem::Group(_)))
    {
        return Vec::new();
    }
    let mut lines = vec![
        wallet_link(label, address),
        format!("<u>All orders from that update ({})</u>", orders.len()),
    ];
    lines.extend(orders.iter().map(|e| format_order(e, coin_names)));
    split_message(&lines)
}

pub fn split_message(lines: &[String]) -> Vec<String> {
    let mut chunks = Vec::new();
    let mut cur = String::new();
    let header = lines.first().cloned().unwrap_or_default();
    for line in lines {
        if !cur.is_empty() && cur.chars().count() + line.chars().count() + 1 > TG_LIMIT {
            chunks.push(cur);
            cur = format!("{header} (cont.)");
        }
        if !cur.is_empty() {
            cur.push('\n');
        }
        cur.push_str(line);
    }
    if !cur.is_empty() {
        chunks.push(cur);
    }
    chunks
}

fn format_liquidation(price: Decimal, mark: Decimal) -> String {
    let away = if !mark.is_zero() {
        (price - mark).abs() / mark * Decimal::from(100)
    } else {
        Decimal::from(999)
    };
    if away > Decimal::from(100) {
        return format!("🟠 Liq <b>{}</b>", price_fmt(price));
    }
    let warning = if away <= Decimal::from(LIQ_WARNING_PERCENT) {
        " ⚠️"
    } else {
        ""
    };
    format!(
        "🟠 Liq <b>{}</b> ({}% away){warning}",
        price_fmt(price),
        num(away, Some(1))
    )
}

pub fn format_position(position: &Value, coin_names: &CoinNames) -> String {
    let size = position.get("szi").map(dec_val).unwrap_or(Decimal::ZERO);
    let value = position
        .get("positionValue")
        .map(dec_val)
        .unwrap_or(Decimal::ZERO);
    let mark = if !size.is_zero() {
        value / size.abs()
    } else {
        Decimal::ZERO
    };
    let coin = position.get("coin").and_then(Value::as_str).unwrap_or("");
    let mut head = format!(
        "{} <b>{} {} {}</b> · <b>${}</b>",
        if size > Decimal::ZERO { "🟢" } else { "🔴" },
        if size > Decimal::ZERO {
            "Long"
        } else {
            "Short"
        },
        num(size.abs(), None),
        html_escape(coin_names.resolve(coin)),
        num(value, Some(2)),
    );
    if let Some(lev) = position.get("leverage").and_then(Value::as_object) {
        if !lev.is_empty() {
            let lv = lev
                .get("value")
                .map(|v| {
                    v.as_i64()
                        .map(|n| n.to_string())
                        .or_else(|| v.as_str().map(ToString::to_string))
                        .unwrap_or_else(|| v.to_string())
                })
                .unwrap_or_default();
            let lt = lev.get("type").and_then(Value::as_str).unwrap_or("");
            head.push_str(&format!(" · {lv}x {}", html_escape(lt)));
        }
    }
    let mut pnl = format_pnl(
        position
            .get("unrealizedPnl")
            .map(dec_val)
            .unwrap_or(Decimal::ZERO),
    );
    if let Some(roe_val) = position.get("returnOnEquity").filter(|v| !v.is_null()) {
        let roe = dec_val(roe_val) * Decimal::from(100);
        pnl.push_str(&format!(" ({}%)", signed(roe, 1)));
    }
    let entry_px = position
        .get("entryPx")
        .and_then(Value::as_str)
        .unwrap_or("0");
    let mut lines = vec![
        head,
        format!(
            "Entry <b>{}</b> · Mark <b>{}</b>",
            price_str(entry_px),
            price_fmt(mark)
        ),
        pnl,
    ];
    if let Some(liq_val) = position.get("liquidationPx").filter(|v| !v.is_null()) {
        lines.push(format_liquidation(dec_val(liq_val), mark));
    }
    lines.join("\n      ")
}

pub fn format_positions(
    label: &str,
    address: &str,
    states: &[Value],
    coin_names: &CoinNames,
) -> Vec<String> {
    let header = wallet_link(label, address);
    let mut positions: Vec<&Value> = Vec::new();
    let mut account = Decimal::ZERO;
    for state in states {
        if let Some(av) = state
            .get("marginSummary")
            .and_then(|m| m.get("accountValue"))
        {
            account += dec_val(av);
        }
        if let Some(arr) = state.get("assetPositions").and_then(Value::as_array) {
            for entry in arr {
                if let Some(pos) = entry.get("position") {
                    let szi = pos.get("szi").map(dec_val).unwrap_or(Decimal::ZERO);
                    if !szi.is_zero() {
                        positions.push(pos);
                    }
                }
            }
        }
    }
    if positions.is_empty() {
        return vec![format!(
            "{header}\nNo open positions. Perp account <b>${}</b>.",
            num(account, Some(2))
        )];
    }
    positions.sort_by(|a, b| {
        let va = a.get("positionValue").map(dec_val).unwrap_or(Decimal::ZERO);
        let vb = b.get("positionValue").map(dec_val).unwrap_or(Decimal::ZERO);
        vb.cmp(&va)
    });
    let total: Decimal = positions
        .iter()
        .map(|p| p.get("positionValue").map(dec_val).unwrap_or(Decimal::ZERO))
        .sum();
    let pnl: Decimal = positions
        .iter()
        .map(|p| p.get("unrealizedPnl").map(dec_val).unwrap_or(Decimal::ZERO))
        .sum();

    let mut lines = vec![
        header,
        format!("<u>Positions ({})</u>", positions.len()),
        format!(
            "Value <b>${}</b> · {} · Perp account <b>${}</b>",
            num(total, Some(2)),
            format_pnl(pnl),
            num(account, Some(2))
        ),
    ];
    for p in positions {
        lines.push(String::new());
        lines.push(format_position(p, coin_names));
    }
    split_message(&lines)
}

fn delay_fmt(seconds: f64) -> String {
    if seconds < 90.0 {
        format!("{seconds:.0}s")
    } else if seconds < 5400.0 {
        format!("{:.0} min", seconds / 60.0)
    } else {
        format!("{:.1} h", seconds / 3600.0)
    }
}

pub fn format_binance_trade(t: &BinanceTrade) -> String {
    let notional = t.qty * t.price;
    let dir = binance_direction(&t.side, &t.position_side);
    let head = format!(
        "{} <b>{dir} {} {}</b> @ <b>{}</b>",
        trade_icon(dir, t.side == "BUY"),
        num(t.qty, None),
        html_escape(&t.base),
        price_fmt(t.price)
    );
    let mut details = vec![format!("<b>${}</b>", num(notional, Some(2)))];
    if !t.pnl.is_zero() {
        details.push(format_pnl(t.pnl));
    }
    if !t.order_type.is_empty() {
        details.push(html_escape(&t.order_type.to_lowercase()));
    }
    if t.more {
        details.push("more of an earlier order".to_string());
    }
    details.push(if t.missed {
        "made while the bot was offline".to_string()
    } else {
        format!("seen after {}", delay_fmt(t.delay))
    });
    format!("{head}\n      {}", details.join(" · "))
}

pub fn format_binance_update(
    label: &str,
    portfolio_id: &str,
    trades: &[BinanceTrade],
) -> Vec<String> {
    let mut lines = vec![
        binance_link(label, portfolio_id),
        String::new(),
        format!("<u>Trades ({})</u>", trades.len()),
    ];
    lines.extend(trades.iter().map(format_binance_trade));
    split_message(&lines)
}

fn ago_fmt(ms: i64, now_ms: i64) -> String {
    let seconds = (now_ms - ms).max(0) as f64 / 1000.0;
    if seconds < 3600.0 {
        format!("{:.0} min ago", seconds / 60.0)
    } else if seconds < 2.0 * 86400.0 {
        format!("{:.0} h ago", seconds / 3600.0)
    } else {
        format!("{:.0} days ago", seconds / 86400.0)
    }
}

pub fn format_binance_position(p: &BinancePosition, now_ms: i64) -> String {
    let side = if p.long { "Long" } else { "Short" };
    let dot = if p.long { "🟢" } else { "🔴" };
    let mut head = match p.qty {
        None => format!("{dot} <b>{side} {}</b> · size unknown", html_escape(&p.base)),
        Some(qty) => {
            let mut h = format!(
                "{dot} <b>{side} {} {}</b>",
                num(qty, None),
                html_escape(&p.base)
            );
            if let Some(price) = p.mark.or(p.entry) {
                let suffix = if p.mark.is_some() { "" } else { " at entry" };
                h.push_str(&format!(" · <b>${}</b>{suffix}", num(qty * price, Some(2))));
            }
            h
        }
    };
    if let Some(ref lev) = p.leverage {
        if !lev.is_empty() {
            head.push_str(&format!(" · {}x", html_escape(lev)));
        }
    }
    let mut lines = vec![head];
    let mut prices = Vec::new();
    if let Some(entry) = p.entry {
        prices.push(format!("Entry <b>{}</b>", price_fmt(entry)));
    }
    if let Some(mark) = p.mark {
        prices.push(format!("Mark <b>{}</b>", price_fmt(mark)));
    }
    if let Some(opened) = p.opened {
        if opened > 0 {
            prices.push(format!("opened {}", ago_fmt(opened, now_ms)));
        }
    }
    if !prices.is_empty() {
        lines.push(prices.join(" · "));
    }
    if let Some(pnl) = p.pnl {
        lines.push(format_pnl(pnl));
    }
    if p.partly_closed && p.qty.is_none() {
        lines.push("partly closed since; it opened before the trades the bot can read".to_string());
    }
    lines.join("\n      ")
}

pub fn format_binance_positions(
    label: &str,
    portfolio_id: &str,
    positions: &[BinancePosition],
    how: PositionsMeta,
    now_ms: i64,
) -> Vec<String> {
    let header = binance_link(label, portfolio_id);
    let source = if how.shown {
        "shown by the trader"
    } else {
        "worked out from their trades"
    };
    let mut lines = if positions.is_empty() {
        vec![format!("{header}\nNo open positions ({source}).")]
    } else {
        let mut sorted = positions.to_vec();
        let val_of = |p: &BinancePosition| -> Decimal {
            match (p.qty, p.mark.or(p.entry)) {
                (Some(q), Some(px)) => q * px,
                _ => Decimal::from(-1),
            }
        };
        sorted.sort_by_key(|a| std::cmp::Reverse(val_of(a)));
        let mut out = vec![
            header,
            format!("<u>Positions ({})</u> · {source}", sorted.len()),
        ];
        for p in &sorted {
            out.push(String::new());
            out.push(format_binance_position(p, now_ms));
        }
        out
    };
    if !how.shown {
        lines.push(String::new());
        lines.push(
            "<i>This trader hides positions, so these are rebuilt from their completed trades of the \
             last 30 days. A position opened before that and never partly closed won't show.</i>"
                .to_string(),
        );
        if how.cut_off {
            lines.push(
                "<i>They trade a lot, so only their most recent trades were read and some sizes \
                 may be off.</i>"
                    .to_string(),
            );
        }
    }
    split_message(&lines)
}

pub fn format_open_orders(
    label: &str,
    address: &str,
    orders: &[Value],
    coin_names: &CoinNames,
    expand: bool,
) -> Vec<String> {
    let header = wallet_link(label, address);
    if orders.is_empty() {
        return vec![format!("{header}\nNo open orders.")];
    }
    let mut lines = vec![header, format!("<u>Open orders ({})</u>", orders.len())];
    let mut ordered = orders.to_vec();
    ordered.sort_by(|a, b| {
        let ca = a.get("coin").and_then(Value::as_str).unwrap_or("");
        let cb = b.get("coin").and_then(Value::as_str).unwrap_or("");
        let ta = a.get("timestamp").and_then(Value::as_i64).unwrap_or(0);
        let tb = b.get("timestamp").and_then(Value::as_i64).unwrap_or(0);
        (ca, ta).cmp(&(cb, tb))
    });
    let events: Vec<OrderEvent> = ordered
        .into_iter()
        .map(|o| OrderEvent::new("new", "open", o.clone(), Some(o)))
        .collect();
    let items: Vec<OrderItem> = if expand {
        events.into_iter().map(OrderItem::Single).collect()
    } else {
        group_orders(&events)
    };
    for item in items {
        let text = match item {
            OrderItem::Group(ev) => format_group(&ev, coin_names),
            OrderItem::Single(ev) => format_order(&ev, coin_names),
        };
        lines.push(text.replacen("📝 New ", "• ", 1));
    }
    split_message(&lines)
}

// ---- Mutes & minimum notional filters ---------------------------------------

pub fn is_hl_coin_muted(coin: &str, coin_names: &CoinNames, muted: &HashSet<String>) -> bool {
    if muted.is_empty() {
        return false;
    }
    let raw = coin.to_uppercase();
    let resolved = coin_names.resolve(coin).to_uppercase();
    if muted.contains(&raw) || muted.contains(&resolved) {
        return true;
    }
    if let Some((base, _)) = resolved.split_once('/') {
        if muted.contains(base) {
            return true;
        }
    }
    false
}

pub fn is_binance_ticker_muted(trade: &BinanceTrade, muted: &HashSet<String>) -> bool {
    if muted.is_empty() {
        return false;
    }
    let base = trade.base.to_uppercase();
    let symbol = trade.symbol.to_uppercase();
    muted.contains(&base)
        || muted.contains(&symbol)
        || muted.iter().any(|m| base_asset(m) == base)
}

pub fn order_notional(e: &OrderEvent) -> Option<Decimal> {
    let sz = Decimal::from_str(event_size_str(e)).ok()?;
    if sz.is_zero() {
        return None;
    }
    let info = e.info.as_ref();
    let is_trigger = info
        .and_then(|i| i.get("isTrigger"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let trigger_px = if is_trigger {
        info.and_then(|i| i.get("triggerPx"))
            .map(dec_val)
            .filter(|d| *d > Decimal::ZERO)
    } else {
        None
    };
    let px = match trigger_px {
        Some(tp) => tp,
        None => e
            .order
            .get("limitPx")
            .and_then(Value::as_str)
            .and_then(|s| Decimal::from_str(s).ok())?,
    };
    Some(sz * px)
}

pub fn filter_hl_events(
    fills: &[Value],
    orders: &[OrderEvent],
    coin_names: &CoinNames,
    muted: &HashSet<String>,
    min_notional: Decimal,
) -> (Vec<Value>, Vec<OrderEvent>) {
    let mut out_fills: Vec<Value> = if muted.is_empty() {
        fills.to_vec()
    } else {
        fills
            .iter()
            .filter(|f| {
                let coin = f.get("coin").and_then(Value::as_str).unwrap_or("");
                !is_hl_coin_muted(coin, coin_names, muted)
            })
            .cloned()
            .collect()
    };
    let mut out_orders: Vec<OrderEvent> = if muted.is_empty() {
        orders.to_vec()
    } else {
        orders
            .iter()
            .filter(|e| !is_hl_coin_muted(e.coin(), coin_names, muted))
            .cloned()
            .collect()
    };

    if min_notional > Decimal::ZERO {
        if !out_fills.is_empty() {
            let mut totals: HashMap<(String, String, String, bool), Decimal> = HashMap::new();
            for f in &out_fills {
                let sz = f.get("sz").map(dec_val).unwrap_or(Decimal::ZERO);
                let px = f.get("px").map(dec_val).unwrap_or(Decimal::ZERO);
                *totals.entry(fill_group_key(f)).or_insert(Decimal::ZERO) += sz * px;
            }
            out_fills.retain(|f| {
                totals
                    .get(&fill_group_key(f))
                    .copied()
                    .unwrap_or(Decimal::ZERO)
                    >= min_notional
            });
        }
        if !out_orders.is_empty() {
            let mut kept = Vec::new();
            for item in group_orders(&out_orders) {
                match item {
                    OrderItem::Group(evs) => {
                        let total: Decimal = evs
                            .iter()
                            .map(|e| order_notional(e).unwrap_or(Decimal::ZERO))
                            .sum();
                        if total >= min_notional {
                            kept.extend(evs);
                        }
                    }
                    OrderItem::Single(ev) => {
                        if order_notional(&ev).map(|n| n >= min_notional).unwrap_or(true) {
                            kept.push(ev);
                        }
                    }
                }
            }
            out_orders = kept;
        }
    }

    (out_fills, out_orders)
}

pub fn filter_binance_trades(
    trades: &[BinanceTrade],
    muted: &HashSet<String>,
    min_notional: Decimal,
) -> Vec<BinanceTrade> {
    trades
        .iter()
        .filter(|t| {
            if is_binance_ticker_muted(t, muted) {
                return false;
            }
            if min_notional > Decimal::ZERO && t.qty * t.price < min_notional {
                return false;
            }
            true
        })
        .cloned()
        .collect()
}

// ---- Multi-coin live chase cards --------------------------------------------

pub fn is_plain_limit(e: &OrderEvent) -> bool {
    let Some(info) = e.info.as_ref() else {
        return true;
    };
    let is_trigger = info
        .get("isTrigger")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let ot = info
        .get("orderType")
        .and_then(Value::as_str)
        .unwrap_or("");
    !is_trigger && !ot.contains("Take Profit") && !ot.contains("Stop")
}

#[derive(Debug, Clone)]
pub struct PositionSnapshot {
    pub coin: String,
    pub szi: Decimal,
    pub entry_px: Option<Decimal>,
    pub position_value: Option<Decimal>,
    pub unrealized_pnl: Option<Decimal>,
}

#[derive(Debug, Clone)]
pub struct PositionContext {
    pub positions: HashMap<String, PositionSnapshot>,
    /// True when backed by clearinghouseState (so absent main/xyz perp coins are known to be Flat).
    pub authoritative: bool,
}

pub fn extract_positions(states: &[Value]) -> HashMap<String, PositionSnapshot> {
    let mut out = HashMap::new();
    for state in states {
        if let Some(arr) = state.get("assetPositions").and_then(Value::as_array) {
            for entry in arr {
                if let Some(pos) = entry.get("position") {
                    let coin = pos.get("coin").and_then(Value::as_str).unwrap_or("");
                    if coin.is_empty() {
                        continue;
                    }
                    let szi = pos.get("szi").map(dec_val).unwrap_or(Decimal::ZERO);
                    if szi.is_zero() {
                        continue;
                    }
                    let entry_px = pos
                        .get("entryPx")
                        .filter(|v| !v.is_null())
                        .map(dec_val)
                        .filter(|d| !d.is_zero());
                    let position_value = pos
                        .get("positionValue")
                        .filter(|v| !v.is_null())
                        .map(dec_val);
                    let unrealized_pnl = pos
                        .get("unrealizedPnl")
                        .filter(|v| !v.is_null())
                        .map(dec_val);
                    out.insert(
                        coin.to_string(),
                        PositionSnapshot {
                            coin: coin.to_string(),
                            szi,
                            entry_px,
                            position_value,
                            unrealized_pnl,
                        },
                    );
                }
            }
        }
    }
    out
}

pub fn infer_position_from_fills(coin: &str, fills: &[Value]) -> Option<PositionSnapshot> {
    // Spot symbols don't carry perp signed positions.
    if coin.starts_with('@') || coin.contains('/') {
        return None;
    }
    let latest = fills
        .iter()
        .filter(|f| {
            f.get("coin").and_then(Value::as_str) == Some(coin)
                && f.get("startPosition")
                    .and_then(|v| v.as_str().or(None))
                    .is_some()
        })
        .max_by_key(|f| {
            (
                f.get("time").and_then(Value::as_i64).unwrap_or(0),
                f.get("tid").and_then(Value::as_i64).unwrap_or(0),
            )
        })?;
    let start = latest.get("startPosition").map(dec_val)?;
    let sz = latest.get("sz").map(dec_val)?;
    let side = latest.get("side").and_then(Value::as_str).unwrap_or("");
    let delta = if side == "B" { sz } else { -sz };
    let end = start + delta;
    let px = latest.get("px").map(dec_val).filter(|d| !d.is_zero());
    let position_value = if !end.is_zero() {
        px.map(|p| end.abs() * p)
    } else {
        None
    };
    Some(PositionSnapshot {
        coin: coin.to_string(),
        szi: end,
        entry_px: None,
        position_value,
        unrealized_pnl: None,
    })
}

fn is_covered_perp_coin(coin: &str) -> bool {
    if coin.is_empty() || coin.starts_with('@') || coin.contains('/') {
        return false;
    }
    !coin.contains(':') || coin.starts_with("xyz:")
}

pub fn format_position_compact(
    coin: &str,
    pos: Option<&PositionSnapshot>,
    coin_names: &CoinNames,
) -> String {
    let label = html_escape(coin_names.resolve(coin));
    let Some(p) = pos.filter(|p| !p.szi.is_zero()) else {
        return format!("⚪ <b>{label}</b>: Flat");
    };
    let icon = if p.szi > Decimal::ZERO { "🟢" } else { "🔴" };
    let dir = if p.szi > Decimal::ZERO {
        "Long"
    } else {
        "Short"
    };
    let mut parts = vec![format!(
        "{icon} <b>{dir} {} {label}</b>",
        num(p.szi.abs(), None)
    )];
    if let Some(val) = p.position_value {
        if val > Decimal::ZERO {
            parts.push(format!("<b>${}</b>", num(val, Some(2))));
        }
    }
    if let Some(entry) = p.entry_px {
        parts.push(format!("Entry <b>{}</b>", price_fmt(entry)));
    }
    if let Some(pnl) = p.unrealized_pnl {
        parts.push(format_pnl(pnl));
    }
    parts.join(" · ")
}

#[derive(Debug, Clone)]
pub struct PriorFillSummary {
    pub sz: Decimal,
    pub notional: Decimal,
    pub pnl: Decimal,
    pub count: usize,
}

#[derive(Debug, Clone)]
pub struct ActiveOidInfo {
    pub sz: Decimal,
    pub px: Option<Decimal>,
    pub side: Option<String>,
}

fn remaining_order_sz(e: &OrderEvent) -> Decimal {
    e.order
        .get("sz")
        .map(dec_val)
        .filter(|d| *d > Decimal::ZERO)
        .unwrap_or_else(|| Decimal::from_str(event_size_str(e)).unwrap_or(Decimal::ZERO))
}

fn order_limit_px(e: &OrderEvent) -> Option<Decimal> {
    e.order
        .get("limitPx")
        .map(dec_val)
        .filter(|d| *d > Decimal::ZERO)
}

#[derive(Debug, Clone)]
pub struct CoinChaseState {
    pub coin: String,
    pub fills: Vec<Value>,
    pub prior_fills: HashMap<(String, String, bool), PriorFillSummary>,
    pub active_limits: Vec<(i64, OrderEvent)>,
    pub inherited_active_oids: HashMap<i64, ActiveOidInfo>,
    pub last_canceled: Vec<(String, Vec<OrderEvent>)>,
    pub recent_canceled_sides: HashSet<String>,
    pub other_orders: Vec<OrderEvent>,
    pub reprices: usize,
    pub inherited_chase: bool,
}

impl CoinChaseState {
    pub fn new(coin: &str) -> Self {
        Self {
            coin: coin.to_string(),
            fills: Vec::new(),
            prior_fills: HashMap::new(),
            active_limits: Vec::new(),
            inherited_active_oids: HashMap::new(),
            last_canceled: Vec::new(),
            recent_canceled_sides: HashSet::new(),
            other_orders: Vec::new(),
            reprices: 0,
            inherited_chase: false,
        }
    }

    pub fn from_session(coin: &str, data: &Value) -> Self {
        let mut prior = HashMap::new();
        if let Some(arr) = data.get("fills").and_then(Value::as_array) {
            for item in arr {
                let side = item
                    .get("side")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let dir = item
                    .get("dir")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let liq = item.get("liq").and_then(Value::as_bool).unwrap_or(false);
                let sz = item.get("sz").map(dec_val).unwrap_or(Decimal::ZERO);
                let notional = item.get("notional").map(dec_val).unwrap_or(Decimal::ZERO);
                let pnl = item.get("pnl").map(dec_val).unwrap_or(Decimal::ZERO);
                let count = item.get("count").and_then(Value::as_u64).unwrap_or(0) as usize;
                prior.insert(
                    (side, dir, liq),
                    PriorFillSummary {
                        sz,
                        notional,
                        pnl,
                        count,
                    },
                );
            }
        }
        let mut active_oids = HashMap::new();
        if let Some(obj) = data.get("active_oids").and_then(Value::as_object) {
            for (k, v) in obj {
                if let Ok(oid) = k.parse::<i64>() {
                    let info = if let Some(inner) = v.as_object() {
                        ActiveOidInfo {
                            sz: inner.get("sz").map(dec_val).unwrap_or(Decimal::ZERO),
                            px: inner.get("px").map(dec_val).filter(|d| *d > Decimal::ZERO),
                            side: inner
                                .get("side")
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                                .map(ToString::to_string),
                        }
                    } else {
                        ActiveOidInfo {
                            sz: dec_val(v),
                            px: None,
                            side: None,
                        }
                    };
                    if info.sz > Decimal::ZERO {
                        active_oids.insert(oid, info);
                    }
                }
            }
        }
        let recent_canceled_sides = data
            .get("recent_canceled_sides")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(Value::as_str)
                    .map(ToString::to_string)
                    .collect()
            })
            .unwrap_or_default();
        let reprices = data.get("reprices").and_then(Value::as_u64).unwrap_or(0) as usize;

        Self {
            coin: coin.to_string(),
            fills: Vec::new(),
            prior_fills: prior,
            active_limits: Vec::new(),
            inherited_active_oids: active_oids,
            last_canceled: Vec::new(),
            recent_canceled_sides,
            other_orders: Vec::new(),
            reprices,
            inherited_chase: true,
        }
    }

    pub fn to_session_dict(&self) -> Value {
        let mut combined = self.prior_fills.clone();
        for g in aggregate_fills(&self.fills) {
            let key = (g.side, g.dir, g.liq);
            combined
                .entry(key)
                .and_modify(|cur| {
                    cur.sz += g.sz;
                    cur.notional += g.notional;
                    cur.pnl += g.pnl;
                    cur.count += g.count;
                })
                .or_insert(PriorFillSummary {
                    sz: g.sz,
                    notional: g.notional,
                    pnl: g.pnl,
                    count: g.count,
                });
        }
        let mut active_oids = serde_json::Map::new();
        for (oid, info) in &self.inherited_active_oids {
            if info.sz > Decimal::ZERO {
                active_oids.insert(
                    oid.to_string(),
                    json!({
                        "sz": info.sz.to_string(),
                        "px": info.px.map(|p| p.to_string()),
                        "side": info.side,
                    }),
                );
            }
        }
        for (oid, ev) in &self.active_limits {
            let sz = remaining_order_sz(ev);
            if sz > Decimal::ZERO {
                active_oids.insert(
                    oid.to_string(),
                    json!({
                        "sz": sz.to_string(),
                        "px": order_limit_px(ev).map(|p| p.to_string()),
                        "side": ev.side(),
                    }),
                );
            }
        }
        let mut rcs: Vec<String> = self.recent_canceled_sides.iter().cloned().collect();
        rcs.sort();
        let fills_json: Vec<Value> = combined
            .into_iter()
            .filter(|(_, v)| v.sz > Decimal::ZERO)
            .map(|((side, dir, liq), v)| {
                json!({
                    "side": side,
                    "dir": dir,
                    "liq": liq,
                    "sz": v.sz.to_string(),
                    "notional": v.notional.to_string(),
                    "pnl": v.pnl.to_string(),
                    "count": v.count,
                })
            })
            .collect();
        json!({
            "reprices": self.reprices,
            "recent_canceled_sides": rcs,
            "active_oids": active_oids,
            "fills": fills_json,
        })
    }

    pub fn is_chasing(&self) -> bool {
        self.reprices > 0 || self.inherited_chase
    }

    pub fn has_active_limit(&self) -> bool {
        !self.active_limits.is_empty() || !self.inherited_active_oids.is_empty()
    }

    pub fn is_empty(&self) -> bool {
        self.fills.is_empty()
            && self.active_limits.is_empty()
            && self.last_canceled.is_empty()
            && self.other_orders.is_empty()
    }

    fn remove_active(&mut self, oid: i64) {
        self.active_limits.retain(|(id, _)| *id != oid);
    }

    fn set_active(&mut self, oid: i64, ev: OrderEvent) {
        if let Some(pos) = self.active_limits.iter().position(|(id, _)| *id == oid) {
            self.active_limits[pos].1 = ev;
        } else {
            self.active_limits.push((oid, ev));
        }
    }

    fn pop_canceled_side(&mut self, side: &str) -> Vec<OrderEvent> {
        if let Some(pos) = self.last_canceled.iter().position(|(s, _)| s == side) {
            self.last_canceled.remove(pos).1
        } else {
            Vec::new()
        }
    }

    fn push_canceled(&mut self, side: &str, ev: OrderEvent, replace: bool) {
        if let Some(pos) = self.last_canceled.iter().position(|(s, _)| s == side) {
            if replace {
                self.last_canceled[pos].1 = vec![ev];
            } else {
                self.last_canceled[pos].1.push(ev);
            }
        } else {
            self.last_canceled.push((side.to_string(), vec![ev]));
        }
    }

    pub fn apply(&mut self, fills: &[Value], orders: &[OrderEvent]) {
        if !fills.is_empty() {
            self.fills.extend(fills.iter().cloned());
            let mut filled_by_oid: HashMap<i64, Decimal> = HashMap::new();
            for f in fills {
                if let Some(oid) = f.get("oid").and_then(Value::as_i64) {
                    *filled_by_oid.entry(oid).or_insert(Decimal::ZERO) +=
                        f.get("sz").map(dec_val).unwrap_or(Decimal::ZERO);
                }
            }
            for (oid, filled_sz) in filled_by_oid {
                if let Some(pos) = self.active_limits.iter().position(|(id, _)| *id == oid) {
                    let cur_sz = Decimal::from_str(
                        self.active_limits[pos]
                            .1
                            .order
                            .get("sz")
                            .and_then(Value::as_str)
                            .unwrap_or("0"),
                    )
                    .unwrap_or(Decimal::ZERO);
                    let rem = cur_sz - filled_sz;
                    if rem <= Decimal::ZERO {
                        self.active_limits.remove(pos);
                    } else if let Some(obj) = self.active_limits[pos].1.order.as_object_mut() {
                        obj.insert("sz".to_string(), Value::String(rem.to_string()));
                    }
                }
                if let Some(cur) = self.inherited_active_oids.get_mut(&oid) {
                    cur.sz -= filled_sz;
                    if cur.sz <= Decimal::ZERO {
                        self.inherited_active_oids.remove(&oid);
                    }
                }
            }
        }

        let new_plain_oids: HashSet<i64> = orders
            .iter()
            .filter(|e| e.kind == "new" && is_plain_limit(e))
            .map(OrderEvent::oid)
            .collect();
        let canceled_plain_oids: HashSet<i64> = orders
            .iter()
            .filter(|e| e.kind == "canceled" && is_plain_limit(e))
            .map(OrderEvent::oid)
            .collect();
        let blink_oids: HashSet<i64> = new_plain_oids
            .intersection(&canceled_plain_oids)
            .copied()
            .collect();
        self.reprices += blink_oids.len();

        let plain_cancels: Vec<&OrderEvent> = orders
            .iter()
            .filter(|e| e.kind == "canceled" && is_plain_limit(e) && !blink_oids.contains(&e.oid()))
            .collect();
        let plain_news: Vec<&OrderEvent> = orders
            .iter()
            .filter(|e| e.kind == "new" && is_plain_limit(e) && !blink_oids.contains(&e.oid()))
            .collect();
        let others: Vec<OrderEvent> = orders
            .iter()
            .filter(|e| !(is_plain_limit(e) && (e.kind == "new" || e.kind == "canceled")))
            .cloned()
            .collect();

        let new_sides_in_batch: HashSet<&str> = plain_news.iter().map(|e| e.side()).collect();

        for e in plain_cancels {
            let oid = e.oid();
            let side = e.side().to_string();
            self.remove_active(oid);
            self.inherited_active_oids.remove(&oid);
            let same_side_active = self
                .active_limits
                .iter()
                .any(|(_, ev)| ev.side() == side);
            if new_sides_in_batch.contains(side.as_str()) || same_side_active {
                self.reprices += 1;
                self.pop_canceled_side(&side);
            } else {
                self.recent_canceled_sides.insert(side.clone());
                let replace = self.reprices > 0;
                self.push_canceled(&side, e.clone(), replace);
            }
        }

        for e in plain_news {
            let oid = e.oid();
            let side = e.side().to_string();
            self.inherited_active_oids.remove(&oid);
            if self.recent_canceled_sides.remove(&side) {
                let prev = self.pop_canceled_side(&side);
                self.reprices += prev.len().max(1);
            }
            self.set_active(oid, e.clone());
        }

        self.other_orders.extend(others);
    }

    pub fn reconcile_open_orders(&mut self, open_orders: &HashMap<i64, Value>) {
        self.active_limits.retain_mut(|(oid, ev)| {
            let Some(live) = open_orders.get(oid) else {
                return false;
            };
            let live_sz = live.get("sz").map(dec_val).unwrap_or(Decimal::ZERO);
            if live_sz <= Decimal::ZERO {
                return false;
            }
            if let Some(obj) = ev.order.as_object_mut() {
                obj.insert("sz".to_string(), Value::String(live_sz.to_string()));
                if let Some(px) = live.get("limitPx").and_then(Value::as_str) {
                    obj.insert("limitPx".to_string(), Value::String(px.to_string()));
                }
            }
            true
        });
        self.inherited_active_oids.retain(|oid, info| {
            let Some(live) = open_orders.get(oid) else {
                return false;
            };
            let live_sz = live.get("sz").map(dec_val).unwrap_or(Decimal::ZERO);
            if live_sz <= Decimal::ZERO {
                return false;
            }
            info.sz = live_sz;
            if let Some(px) = live
                .get("limitPx")
                .map(dec_val)
                .filter(|d| *d > Decimal::ZERO)
            {
                info.px = Some(px);
            }
            if let Some(s) = live
                .get("side")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                info.side = Some(s.to_string());
            }
            true
        });
    }

    pub fn prune_filtered_closings(&mut self, fills: &[Value], orders: &[OrderEvent]) {
        for e in orders {
            if e.kind == "canceled" && is_plain_limit(e) {
                let oid = e.oid();
                self.remove_active(oid);
                self.inherited_active_oids.remove(&oid);
            }
        }
        let mut filled_by_oid: HashMap<i64, Decimal> = HashMap::new();
        for f in fills {
            if let Some(oid) = f.get("oid").and_then(Value::as_i64) {
                *filled_by_oid.entry(oid).or_insert(Decimal::ZERO) +=
                    f.get("sz").map(dec_val).unwrap_or(Decimal::ZERO);
            }
        }
        for (oid, filled_sz) in filled_by_oid {
            if let Some(pos) = self.active_limits.iter().position(|(id, _)| *id == oid) {
                let cur_sz = remaining_order_sz(&self.active_limits[pos].1);
                let rem = cur_sz - filled_sz;
                if rem <= Decimal::ZERO {
                    self.active_limits.remove(pos);
                } else if let Some(obj) = self.active_limits[pos].1.order.as_object_mut() {
                    obj.insert("sz".to_string(), Value::String(rem.to_string()));
                }
            }
            if let Some(cur) = self.inherited_active_oids.get_mut(&oid) {
                cur.sz -= filled_sz;
                if cur.sz <= Decimal::ZERO {
                    self.inherited_active_oids.remove(&oid);
                }
            }
        }
    }

    pub fn format_fills(&self, coin_names: &CoinNames) -> Vec<String> {
        let mut out = Vec::new();
        for g in aggregate_fills(&self.fills) {
            let mut block = format_fill(&g, coin_names);
            if let Some(prior) = self.prior_fills.get(&(g.side.clone(), g.dir.clone(), g.liq)) {
                if prior.sz > Decimal::ZERO {
                    let tot_sz = prior.sz + g.sz;
                    let tot_notional = prior.notional + g.notional;
                    let tot_pnl = prior.pnl + g.pnl;
                    let tot_avg = if !tot_sz.is_zero() {
                        tot_notional / tot_sz
                    } else {
                        Decimal::ZERO
                    };
                    let mut parts = vec![
                        format!(
                            "Chase total: <b>{} {}</b> @ <b>{}</b>",
                            num(tot_sz, None),
                            html_escape(coin_names.resolve(&self.coin)),
                            price_fmt(tot_avg)
                        ),
                        format!("<b>${}</b>", num(tot_notional, Some(2))),
                    ];
                    if !tot_pnl.is_zero() {
                        parts.push(format_pnl(tot_pnl));
                    }
                    block.push_str(&format!("\n      <i>{}</i>", parts.join(" · ")));
                }
            }
            out.push(block);
        }
        out
    }

    pub fn format_orders(&self, coin_names: &CoinNames) -> Vec<String> {
        let mut lines = Vec::new();
        // Chasing coins collapse their plain limit orders into one line in `format_chase_status`,
        // so only non-chase coins list plain limit orders individually here.
        if !self.is_chasing() {
            let active: Vec<OrderEvent> =
                self.active_limits.iter().map(|(_, e)| e.clone()).collect();
            if !active.is_empty() {
                for item in group_orders(&active) {
                    lines.push(match item {
                        OrderItem::Group(ev) => format_group(&ev, coin_names),
                        OrderItem::Single(ev) => format_order(&ev, coin_names),
                    });
                }
            } else if !self.last_canceled.is_empty() {
                let canceled_all: Vec<OrderEvent> = self
                    .last_canceled
                    .iter()
                    .flat_map(|(_, evs)| evs.iter().cloned())
                    .collect();
                for item in group_orders(&canceled_all) {
                    lines.push(match item {
                        OrderItem::Group(ev) => format_group(&ev, coin_names),
                        OrderItem::Single(ev) => format_order(&ev, coin_names),
                    });
                }
            }
        }

        if !self.other_orders.is_empty() {
            for item in group_orders(&self.other_orders) {
                lines.push(match item {
                    OrderItem::Group(ev) => format_group(&ev, coin_names),
                    OrderItem::Single(ev) => format_order(&ev, coin_names),
                });
            }
        }
        lines
    }

    pub fn format_chase_status(&self, coin_names: &CoinNames) -> Option<String> {
        if !self.is_chasing() {
            return None;
        }
        let chase_side: Option<&str> = self
            .active_limits
            .first()
            .map(|(_, e)| e.side())
            .filter(|s| !s.is_empty())
            .or_else(|| {
                self.inherited_active_oids
                    .values()
                    .find_map(|i| i.side.as_deref())
            })
            .or_else(|| {
                self.last_canceled
                    .first()
                    .map(|(s, _)| s.as_str())
                    .filter(|s| !s.is_empty())
            });

        let mut filled_sz = Decimal::ZERO;
        for ((side, _, _), prior) in &self.prior_fills {
            if chase_side.is_none() || chase_side == Some(side.as_str()) {
                filled_sz += prior.sz;
            }
        }
        for g in aggregate_fills(&self.fills) {
            if chase_side.is_none() || chase_side == Some(g.side.as_str()) {
                filled_sz += g.sz;
            }
        }

        let mut active_rem_sz = Decimal::ZERO;
        let mut active_rem_notional = Decimal::ZERO;
        for (_, ev) in &self.active_limits {
            if chase_side.is_none() || chase_side == Some(ev.side()) {
                let sz = remaining_order_sz(ev);
                active_rem_sz += sz;
                if let Some(px) = order_limit_px(ev) {
                    active_rem_notional += sz * px;
                }
            }
        }
        for info in self.inherited_active_oids.values() {
            if chase_side.is_none() || info.side.is_none() || info.side.as_deref() == chase_side {
                active_rem_sz += info.sz;
                if let Some(px) = info.px {
                    active_rem_notional += info.sz * px;
                }
            }
        }

        let coin_lbl = html_escape(coin_names.resolve(&self.coin));
        let rep = if self.reprices > 0 {
            format!(" <i>(repriced {}×)</i>", self.reprices)
        } else {
            String::new()
        };

        if active_rem_sz > Decimal::ZERO {
            let head = match chase_side {
                Some(s) => format!("<b>{} {} {coin_lbl}</b>", side_word(s), num(active_rem_sz, None)),
                None => format!("<b>{} {coin_lbl}</b>", num(active_rem_sz, None)),
            };
            let px_part = if active_rem_notional > Decimal::ZERO {
                let avg_px = active_rem_notional / active_rem_sz;
                format!(
                    " @ <b>{}</b> (${})",
                    price_fmt(avg_px),
                    num(active_rem_notional, Some(2))
                )
            } else {
                String::new()
            };
            if filled_sz > Decimal::ZERO {
                let total = filled_sz + active_rem_sz;
                let pct = ((filled_sz * Decimal::from(100)) / total)
                    .round_dp(0)
                    .clamp(Decimal::ONE, Decimal::from(99));
                return Some(format!("🔄 {head}{px_part} left · {pct}% filled{rep}"));
            }
            return Some(format!("🔄 {head}{px_part}{rep}"));
        }

        let mut canceled_rem_sz = Decimal::ZERO;
        let mut canceled_rem_notional = Decimal::ZERO;
        for (side, evs) in &self.last_canceled {
            if chase_side.is_none() || chase_side == Some(side.as_str()) {
                for ev in evs {
                    let sz = remaining_order_sz(ev);
                    canceled_rem_sz += sz;
                    if let Some(px) = order_limit_px(ev) {
                        canceled_rem_notional += sz * px;
                    }
                }
            }
        }

        if canceled_rem_sz > Decimal::ZERO {
            let not_part = if canceled_rem_notional > Decimal::ZERO {
                format!(" (${})", num(canceled_rem_notional, Some(2)))
            } else {
                String::new()
            };
            if filled_sz > Decimal::ZERO {
                let total = filled_sz + canceled_rem_sz;
                let pct = ((filled_sz * Decimal::from(100)) / total)
                    .round_dp(0)
                    .clamp(Decimal::ONE, Decimal::from(99));
                return Some(format!(
                    "❌ <b>{coin_lbl}</b> stopped · <b>{} {coin_lbl}</b> unfilled{not_part} · {pct}% filled{rep}",
                    num(canceled_rem_sz, None),
                ));
            }
            let head = match chase_side {
                Some(s) => format!(
                    "<b>{} {} {coin_lbl}</b>",
                    side_word(s),
                    num(canceled_rem_sz, None)
                ),
                None => format!("<b>{} {coin_lbl}</b>", num(canceled_rem_sz, None)),
            };
            let avg_px = if canceled_rem_notional > Decimal::ZERO {
                format!(" @ <b>{}</b>", price_fmt(canceled_rem_notional / canceled_rem_sz))
            } else {
                String::new()
            };
            return Some(format!("❌ {head}{avg_px}{not_part} canceled{rep}"));
        }

        if filled_sz > Decimal::ZERO {
            return Some(format!(
                "✅ <b>{coin_lbl}</b> complete · <b>{} {coin_lbl}</b> filled{rep}",
                num(filled_sz, None),
            ));
        }

        None
    }
}

#[derive(Debug, Default, Clone)]
pub struct LiveCard {
    pub message_id: i64,
    pub updated_at: f64,
    pub coins: Vec<(String, CoinChaseState)>,
}

impl LiveCard {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        !self.coins.iter().any(|(_, cs)| !cs.is_empty())
    }

    pub fn has_active_chase(&self) -> bool {
        self.coins
            .iter()
            .any(|(_, cs)| cs.is_chasing() && cs.has_active_limit())
    }

    pub fn apply(
        &mut self,
        fills: &[Value],
        orders: &[OrderEvent],
        saved_sessions: Option<&HashMap<String, Value>>,
        live_open_orders: Option<&HashMap<i64, Value>>,
    ) -> HashMap<String, CoinChaseState> {
        let mut fills_by_coin: HashMap<String, Vec<Value>> = HashMap::new();
        let mut orders_by_coin: HashMap<String, Vec<OrderEvent>> = HashMap::new();
        let mut seen_coins: Vec<String> = Vec::new();

        for f in fills {
            let c = f
                .get("coin")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            if !fills_by_coin.contains_key(&c) && !orders_by_coin.contains_key(&c) {
                seen_coins.push(c.clone());
            }
            fills_by_coin.entry(c).or_default().push(f.clone());
        }
        for e in orders {
            let c = e.coin().to_string();
            if !fills_by_coin.contains_key(&c) && !orders_by_coin.contains_key(&c) {
                seen_coins.push(c.clone());
            }
            orders_by_coin.entry(c).or_default().push(e.clone());
        }

        let mut chased = HashMap::new();
        for c in seen_coins {
            let existing_pos = self.coins.iter().position(|(name, _)| name == &c);
            let mut cs = match existing_pos {
                Some(pos) => self.coins[pos].1.clone(),
                None => match saved_sessions.and_then(|m| m.get(&c)) {
                    Some(saved) => CoinChaseState::from_session(&c, saved),
                    None => CoinChaseState::new(&c),
                },
            };
            let cf = fills_by_coin.get(&c).map(Vec::as_slice).unwrap_or(&[]);
            let co = orders_by_coin.get(&c).map(Vec::as_slice).unwrap_or(&[]);
            cs.apply(cf, co);
            if let Some(open) = live_open_orders {
                cs.reconcile_open_orders(open);
            }
            if cs.is_chasing() {
                chased.insert(c.clone(), cs.clone());
            }
            if cs.is_empty() {
                if let Some(pos) = existing_pos {
                    self.coins.remove(pos);
                }
            } else if let Some(pos) = existing_pos {
                self.coins[pos].1 = cs;
            } else {
                self.coins.push((c, cs));
            }
        }
        if let Some(open) = live_open_orders {
            for (c, cs) in &mut self.coins {
                if !chased.contains_key(c) {
                    cs.reconcile_open_orders(open);
                    if cs.is_chasing() {
                        chased.insert(c.clone(), cs.clone());
                    }
                }
            }
            self.coins.retain(|(_, cs)| !cs.is_empty());
        }
        chased
    }

    pub fn prune_filtered_closings(&mut self, fills: &[Value], orders: &[OrderEvent]) {
        for (c, cs) in &mut self.coins {
            let cf: Vec<Value> = fills
                .iter()
                .filter(|f| f.get("coin").and_then(Value::as_str) == Some(c.as_str()))
                .cloned()
                .collect();
            let co: Vec<OrderEvent> = orders
                .iter()
                .filter(|e| e.coin() == c.as_str())
                .cloned()
                .collect();
            if !cf.is_empty() || !co.is_empty() {
                cs.prune_filtered_closings(&cf, &co);
            }
        }
        self.coins.retain(|(_, cs)| !cs.is_empty());
    }

    pub fn has_any_chase(&self) -> bool {
        self.coins.iter().any(|(_, cs)| cs.is_chasing())
    }

    pub fn chasing_coins(&self) -> Vec<String> {
        self.coins
            .iter()
            .filter(|(_, cs)| cs.is_chasing())
            .map(|(c, _)| c.clone())
            .collect()
    }

    pub fn format(
        &self,
        label: &str,
        address: &str,
        coin_names: &CoinNames,
        positions: Option<&PositionContext>,
    ) -> Vec<String> {
        let mut header = wallet_link(label, address);
        let chasing_states: Vec<&CoinChaseState> = self
            .coins
            .iter()
            .map(|(_, cs)| cs)
            .filter(|cs| cs.is_chasing())
            .collect();
        if !chasing_states.is_empty() {
            let verb = if chasing_states.iter().any(|cs| cs.has_active_limit()) {
                "Chasing"
            } else {
                "Chase"
            };
            let names: Vec<String> = chasing_states
                .iter()
                .map(|cs| html_escape(coin_names.resolve(&cs.coin)))
                .collect();
            header.push_str(&format!(" · 🔄 {verb} <b>{}</b>", names.join(", ")));
        }

        let mut lines = vec![header];
        let fill_lines: Vec<String> = self
            .coins
            .iter()
            .flat_map(|(_, cs)| cs.format_fills(coin_names))
            .collect();
        if !fill_lines.is_empty() {
            lines.push(String::new());
            lines.extend(fill_lines);
        }

        let chase_lines: Vec<String> = self
            .coins
            .iter()
            .filter_map(|(_, cs)| cs.format_chase_status(coin_names))
            .collect();
        if !chase_lines.is_empty() {
            lines.push(String::new());
            lines.push("<u>Chase</u>".to_string());
            lines.extend(chase_lines);
        }

        let order_lines: Vec<String> = self
            .coins
            .iter()
            .flat_map(|(_, cs)| cs.format_orders(coin_names))
            .collect();
        if !order_lines.is_empty() {
            lines.push(String::new());
            lines.push("<u>Orders</u>".to_string());
            lines.extend(order_lines);
        }

        if let Some(pos_ctx) = positions {
            if !chasing_states.is_empty() {
                let mut pos_lines = Vec::new();
                for cs in &chasing_states {
                    if let Some(snap) = pos_ctx.positions.get(&cs.coin) {
                        pos_lines.push(format_position_compact(&cs.coin, Some(snap), coin_names));
                    } else if pos_ctx.authoritative && is_covered_perp_coin(&cs.coin) {
                        pos_lines.push(format_position_compact(&cs.coin, None, coin_names));
                    }
                }
                if !pos_lines.is_empty() {
                    lines.push(String::new());
                    lines.push("<u>Current position</u>".to_string());
                    lines.extend(pos_lines);
                }
            }
        }
        split_message(&lines)
    }
}
