use crate::model::{
    PaperOrder, PaperOrderEvent, PaperOrderKind, PaperOrderStatus, StrategyParams, TradeDirection,
};
const QTY_STEP: f64 = 0.001;
const TICK_SIZE: f64 = 0.10;

/// Strict paper/live execution Take-Profit scaling factor (70%).
/// Applied at execution/exit-evaluation time so persisted strategy TP values
/// are never mutated or compounded across restarts.
pub const TP_EXECUTION_SCALE: f64 = 0.70;

/// Returns the effective paper/live take-profit threshold (70% of the strategy's TP value).
#[inline]
pub fn scale_tp_value(tp: f64) -> f64 {
    tp * TP_EXECUTION_SCALE
}

/// Pure local exchange-order emulator. It is deliberately independent of
/// network clients so paper, replay, and research can consume identical order
/// transitions and event records.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PaperOrderEngine {
    pub orders: Vec<PaperOrder>,
    pub events: Vec<PaperOrderEvent>,
}

impl PaperOrderEngine {
    pub fn place_long(&mut self, symbol: &str, entry: f64, qty: f64, atr: f64, ts: i64) {
        self.place_signed(TradeDirection::Long, symbol, entry, qty, atr, None, ts);
    }

    pub fn place_short(&mut self, symbol: &str, entry: f64, qty: f64, atr: f64, ts: i64) {
        self.place_signed(TradeDirection::Short, symbol, entry, qty, atr, None, ts);
    }

    /// Places a long bracket whose first protective levels are supplied by a
    /// grid strategy. The order state is still represented by the same shared
    /// stop/TP objects used by paper execution; subsequent grid fills reduce
    /// both remaining quantities together.
    pub fn place_long_grid(
        &mut self,
        symbol: &str,
        qty: f64,
        stop_price: f64,
        target_price: f64,
        ts: i64,
    ) {
        // Do not let malformed research/runtime state create NaN, infinite, or
        // non-positive exchange orders.  Callers normally validate these
        // values, but the order engine is also used after state restoration.
        if !qty.is_finite()
            || qty <= 0.0
            || !stop_price.is_finite()
            || stop_price <= 0.0
            || !target_price.is_finite()
            || target_price <= 0.0
        {
            return;
        }
        let tick = |p: f64| (p / TICK_SIZE).round() * TICK_SIZE;
        let id = |kind: &str| format!("PAPER-{kind}-{symbol}-{ts}");
        let stop_id = id("STOP");
        let tp_id = id("TP1");
        let target_qty = (qty / QTY_STEP).floor() * QTY_STEP;
        self.orders = vec![
            PaperOrder {
                order_id: stop_id.clone(),
                symbol: symbol.to_string(),
                kind: PaperOrderKind::StopMarket,
                qty,
                remaining_qty: qty,
                trigger_or_limit_price: tick(stop_price),
                post_only: false,
                reduce_only: true,
                status: PaperOrderStatus::Open,
                created_at: ts,
                updated_at: ts,
            },
            PaperOrder {
                order_id: tp_id.clone(),
                symbol: symbol.to_string(),
                kind: PaperOrderKind::Tp1Limit,
                qty: target_qty,
                remaining_qty: target_qty,
                trigger_or_limit_price: tick(target_price),
                post_only: false,
                reduce_only: true,
                status: PaperOrderStatus::Open,
                created_at: ts,
                updated_at: ts,
            },
        ];
        self.event(&stop_id, "PLACED_STOP_MARKET", qty, tick(stop_price), ts);
        self.event(
            &tp_id,
            "PLACED_TP1_LIMIT",
            target_qty,
            tick(target_price),
            ts,
        );
    }

    /// Records one equal-size grid reduction and lowers both shared
    /// reduce-only orders by the same filled quantity. The caller owns the
    /// position ledger and should call `fill_stop` or `fill_tp1_signed` for
    /// the final full close.
    pub fn fill_grid_partial(&mut self, qty: f64, price: f64, ts: i64) {
        if qty <= 0.0 || !qty.is_finite() {
            return;
        }
        for order in &mut self.orders {
            if matches!(
                order.status,
                PaperOrderStatus::Open | PaperOrderStatus::Amended
            ) {
                let reduction = qty.min(order.remaining_qty.max(0.0));
                order.remaining_qty -= reduction;
                order.updated_at = ts;
            }
        }
        self.event(
            &format!("PAPER-GRID-{ts}"),
            "FILLED_GRID_PARTIAL",
            qty,
            price,
            ts,
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn place_signed(
        &mut self,
        direction: TradeDirection,
        symbol: &str,
        entry: f64,
        qty: f64,
        atr: f64,
        take_profit_pct: Option<f64>,
        ts: i64,
    ) {
        // This is a pure execution boundary: fail closed before rounding or
        // persisting any order when restored/caller-provided values are not
        // finite and positive.
        if !entry.is_finite()
            || entry <= 0.0
            || !qty.is_finite()
            || qty <= 0.0
            || !atr.is_finite()
            || atr <= 0.0
        {
            return;
        }
        let tick = |p: f64| (p / TICK_SIZE).round() * TICK_SIZE;
        let id = |kind: &str| format!("PAPER-{kind}-{symbol}-{ts}");
        let stop_id = id("STOP");
        let tp_id = id("TP1");
        // The canonical bracket is always all-in/all-out. Quantity thresholds
        // only validate exchange lot sizing; they never create a runner leg.
        let tp_qty = (qty / QTY_STEP).floor() * QTY_STEP;
        let stop = tick(match direction {
            TradeDirection::Long | TradeDirection::Combined => entry - 1.5 * atr,
            TradeDirection::Short => entry + 1.5 * atr,
        });
        let target = tick(match take_profit_pct {
            Some(pct) if pct.is_finite() && pct > 0.0 => {
                let effective_pct = scale_tp_value(pct);
                match direction {
                    TradeDirection::Long | TradeDirection::Combined => {
                        entry * (1.0 + effective_pct)
                    }
                    TradeDirection::Short => entry * (1.0 - effective_pct),
                }
            }
            _ => {
                let effective_dist = scale_tp_value(1.5 * atr);
                match direction {
                    TradeDirection::Long | TradeDirection::Combined => entry + effective_dist,
                    TradeDirection::Short => entry - effective_dist,
                }
            }
        });
        self.orders = vec![
            PaperOrder {
                order_id: stop_id.clone(),
                symbol: symbol.to_string(),
                kind: PaperOrderKind::StopMarket,
                qty,
                remaining_qty: qty,
                trigger_or_limit_price: stop,
                post_only: false,
                reduce_only: true,
                status: PaperOrderStatus::Open,
                created_at: ts,
                updated_at: ts,
            },
            PaperOrder {
                order_id: tp_id.clone(),
                symbol: symbol.to_string(),
                kind: PaperOrderKind::Tp1Limit,
                qty: tp_qty,
                remaining_qty: tp_qty,
                trigger_or_limit_price: target,
                // TP1 is a marketable protective exit in the shared execution
                // model. It must receive taker fees and adverse impact in both
                // paper and replay; a maker flag would invalidate parity.
                post_only: false,
                reduce_only: true,
                status: PaperOrderStatus::Open,
                created_at: ts,
                updated_at: ts,
            },
        ];
        self.event(&stop_id, "PLACED_STOP_MARKET", qty, stop, ts);
        self.event(&tp_id, "PLACED_TP1_LIMIT", tp_qty, target, ts);
    }

    pub fn fill_tp1(&mut self, qty: f64, price: f64, entry: f64, ts: i64) {
        self.fill_tp1_signed(TradeDirection::Long, qty, price, entry, ts);
    }

    pub fn fill_tp1_signed(
        &mut self,
        _direction: TradeDirection,
        _qty: f64,
        price: f64,
        _entry: f64,
        ts: i64,
    ) {
        let mut filled_id = None;
        let mut filled_qty = 0.0;
        for order in &mut self.orders {
            if matches!(order.kind, PaperOrderKind::Tp1Limit)
                && matches!(
                    order.status,
                    PaperOrderStatus::Open | PaperOrderStatus::Amended
                )
            {
                filled_qty = order.remaining_qty;
                order.remaining_qty = 0.0;
                order.status = PaperOrderStatus::Filled;
                order.updated_at = ts;
                filled_id = Some(order.order_id.clone());
            }
        }
        if let Some(id) = filled_id
            && filled_qty > 0.0
        {
            self.event(&id, "FILLED_TP1", filled_qty, price, ts);
        }
        // A target fill closes the complete position and cancels its OCO stop.
        for order in &mut self.orders {
            if matches!(order.kind, PaperOrderKind::StopMarket)
                && matches!(
                    order.status,
                    PaperOrderStatus::Open | PaperOrderStatus::Amended
                )
            {
                order.status = PaperOrderStatus::Cancelled;
                order.remaining_qty = 0.0;
                order.updated_at = ts;
                self_event(
                    &mut self.events,
                    order.order_id.clone(),
                    "CANCELLED_STOP_OCO",
                    0.0,
                    price,
                    ts,
                );
            }
        }
    }

    pub fn fill_stop(&mut self, qty: f64, price: f64, ts: i64) {
        let mut ids = Vec::new();
        for order in &mut self.orders {
            if matches!(
                order.status,
                PaperOrderStatus::Open | PaperOrderStatus::Amended
            ) {
                let is_stop = matches!(order.kind, PaperOrderKind::StopMarket);
                order.status = if is_stop {
                    PaperOrderStatus::Filled
                } else {
                    PaperOrderStatus::Cancelled
                };
                order.remaining_qty = 0.0;
                order.updated_at = ts;
                ids.push((order.order_id.clone(), is_stop));
            }
        }
        for (id, is_stop) in ids {
            self.event(
                &id,
                if is_stop {
                    "FILLED_STOP_MARKET"
                } else {
                    "CANCELLED_TP1"
                },
                qty,
                price,
                ts,
            );
        }
    }

    pub fn end_of_data(&mut self, qty: f64, price: f64, ts: i64) {
        self.fill_stop(qty, price, ts);
    }

    pub fn reconcile_orphans(&mut self, has_position: bool, ts: i64) {
        if !has_position {
            let ids: Vec<_> = self
                .orders
                .iter()
                .filter(|o| matches!(o.status, PaperOrderStatus::Open | PaperOrderStatus::Amended))
                .map(|o| o.order_id.clone())
                .collect();
            for order in &mut self.orders {
                if ids.contains(&order.order_id) {
                    order.status = PaperOrderStatus::Cancelled;
                    order.remaining_qty = 0.0;
                    order.updated_at = ts;
                }
            }
            for id in ids {
                self.event(&id, "RESTART_CANCEL_ORPHAN", 0.0, 0.0, ts);
            }
        }
    }

    fn event(&mut self, id: &str, event: &str, qty: f64, price: f64, ts: i64) {
        self_event(&mut self.events, id.to_string(), event, qty, price, ts);
    }
}

fn self_event(
    target: &mut Vec<PaperOrderEvent>,
    id: String,
    event: &str,
    qty: f64,
    price: f64,
    ts: i64,
) {
    target.push(PaperOrderEvent {
        event_id: format!("{id}-{event}-{ts}"),
        order_id: id,
        event: event.to_string(),
        ts,
        qty,
        price,
    });
}

fn round_tick(price: f64) -> f64 {
    (price / TICK_SIZE).round() * TICK_SIZE
}

/// One causal decision from the shared all-out bracket exit engine.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AdaptiveExitAction {
    Hold,
    Partial { qty: f64, reason: &'static str },
    Full { reason: &'static str },
}

#[derive(Debug, Clone, Copy)]
pub struct AdaptiveExitInput<'a> {
    pub entry_price: f64,
    pub current_price: f64,
    pub qty: f64,
    pub initial_qty: f64,
    pub exit_stage: u8,
    pub exit_levels: usize,
    pub equal_dollar_sizing: bool,
    pub bar_time: i64,
    pub last_exit_bar_time: Option<i64>,
    pub risk_reason: Option<&'a str>,
    pub strategy_exit: bool,
    pub reversal: bool,
}

fn stable_reason(reason: Option<&str>) -> &'static str {
    match reason {
        Some("TAKE_PROFIT") => "TAKE_PROFIT",
        Some("STOP_LOSS") => "STOP_LOSS",
        _ => "INVALIDATION",
    }
}

/// Shared paper/backtest/optimizer exit policy. It is intentionally pure: all
/// inputs are from the entry snapshot, the current quote, a completed-candle
/// grid, and the latest completed-candle TECHNICAL forecast.
pub fn adaptive_exit_decision(input: AdaptiveExitInput<'_>) -> AdaptiveExitAction {
    if !input.qty.is_finite()
        || !input.entry_price.is_finite()
        || !input.current_price.is_finite()
        || input.qty <= 0.0
        || input.entry_price <= 0.0
        || input.current_price <= 0.0
    {
        return AdaptiveExitAction::Hold;
    }
    if matches!(input.risk_reason, Some("STOP_LOSS")) {
        return AdaptiveExitAction::Full {
            reason: "STOP_LOSS",
        };
    }
    let risk_profit = matches!(input.risk_reason, Some("TAKE_PROFIT"));
    let new_bar = input.last_exit_bar_time != Some(input.bar_time);
    if !new_bar {
        return AdaptiveExitAction::Hold;
    }
    // Signal-driven exits are intentionally disabled. The canonical long bot
    // exits only through the persistent STOP_MARKET/TP1 state machine.
    if risk_profit || input.strategy_exit {
        // Follow the promoted strategy's exact exit scaling: divide initial_qty
        // across `exit_levels` using EqualQuantity or EqualDollar sizing,
        // quantized to Bybit's 0.001 BTC lot step. The final tranche (or any
        // split that would leave dust < 0.001 BTC) closes the full remainder.
        let exit_reason = if risk_profit {
            stable_reason(input.risk_reason)
        } else {
            "STRATEGY_EXIT"
        };
        let levels = input.exit_levels.max(1);
        let stage = input.exit_stage as usize;
        if levels > 1 && stage + 1 < levels {
            let step = tr_data::EXECUTION_QTY_STEP;
            let raw = if input.equal_dollar_sizing {
                (input.entry_price * input.initial_qty / levels as f64 / input.current_price)
                    .max(0.0)
            } else {
                input.initial_qty / levels as f64
            };
            let tranche = (raw / step).floor() * step;
            let rem = ((input.qty - tranche) / step).round() * step;
            if tranche >= step && rem >= step {
                return AdaptiveExitAction::Partial {
                    qty: tranche,
                    reason: exit_reason,
                };
            }
        }
        return AdaptiveExitAction::Full {
            reason: exit_reason,
        };
    }
    AdaptiveExitAction::Hold
}

/// Applies the same adverse market-impact model used by the long backtester to
/// an intrabar protective trigger. Paper exits must not book the raw trigger as
/// if a market sell were filled at the trigger's midpoint.
pub fn long_trigger_fill_price(trigger_price: f64, slippage_bps: f64) -> f64 {
    if !trigger_price.is_finite() || trigger_price <= 0.0 {
        return trigger_price;
    }
    trigger_price * (1.0 - slippage_bps.max(0.0) / 10_000.0)
}

/// A short protective trigger is covered by a market buy, so adverse impact
/// moves the executable price above the trigger.
pub fn short_trigger_fill_price(trigger_price: f64, slippage_bps: f64) -> f64 {
    if !trigger_price.is_finite() || trigger_price <= 0.0 {
        return trigger_price;
    }
    trigger_price * (1.0 + slippage_bps.max(0.0) / 10_000.0)
}

/// A long protective stop is a market order after its trigger. If price has
/// already traded below the trigger, the first executable price is the worse
/// of the trigger and the observed market price; never book an optimistic
/// trigger fill on a gap.
pub fn long_stop_fill_price(trigger_price: f64, market_price: f64, slippage_bps: f64) -> f64 {
    let executable = if market_price.is_finite() && market_price > 0.0 {
        trigger_price.min(market_price)
    } else {
        trigger_price
    };
    long_trigger_fill_price(executable, slippage_bps)
}

/// Short stop counterpart: a gap above the trigger must not produce an
/// optimistic fill below the observed market price.
pub fn short_stop_fill_price(trigger_price: f64, market_price: f64, slippage_bps: f64) -> f64 {
    let executable = if market_price.is_finite() && market_price > 0.0 {
        trigger_price.max(market_price)
    } else {
        trigger_price
    };
    short_trigger_fill_price(executable, slippage_bps)
}

/// Allocates the original entry fee across a partial fill and returns the
/// fee-inclusive accounting values used by paper and backtest execution.
#[allow(clippy::too_many_arguments)]
pub fn exit_fill_accounting(
    entry_price: f64,
    exit_price: f64,
    qty: f64,
    initial_qty: f64,
    total_entry_fee: f64,
    exit_fee: f64,
    leverage: f64,
) -> (f64, f64, f64, f64, f64) {
    exit_fill_accounting_signed(
        TradeDirection::Long,
        entry_price,
        exit_price,
        qty,
        initial_qty,
        total_entry_fee,
        exit_fee,
        leverage,
    )
}

/// Direction-aware counterpart to [`exit_fill_accounting`]. Shorts earn
/// `(entry_price - exit_price) * qty`.
#[allow(clippy::too_many_arguments)]
pub fn exit_fill_accounting_signed(
    direction: TradeDirection,
    entry_price: f64,
    exit_price: f64,
    qty: f64,
    initial_qty: f64,
    total_entry_fee: f64,
    exit_fee: f64,
    leverage: f64,
) -> (f64, f64, f64, f64, f64) {
    let entry_fee = if initial_qty > 0.0 {
        total_entry_fee * (qty / initial_qty).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let gross = match direction {
        TradeDirection::Long | TradeDirection::Combined => (exit_price - entry_price) * qty,
        TradeDirection::Short => (entry_price - exit_price) * qty,
    };
    let costs = entry_fee + exit_fee;
    let net = gross - costs;
    let released_margin = entry_price * qty / leverage.max(1.0);
    (gross, costs, net, released_margin, entry_fee)
}

/// Evaluates the fixed, all-out ATR bracket. Legacy state fields remain only
/// for deserializing older snapshots; they do not alter this decision.
#[derive(Debug, Clone)]
pub struct RiskTracker {
    pub symbol: String,
    pub direction: TradeDirection,
    pub entry_price: f64,
    pub qty: f64,
    pub peak_price: f64,
    pub entry_atr: f64,
    pub params: StrategyParams,
    pub exit_stage: u8,
}

impl RiskTracker {
    /// Approximate round-trip taker fees plus a small execution buffer. This is
    /// deliberately expressed as an underlying-price move, not a leveraged
    /// return, so a protected trade cannot give back its fee budget.
    pub fn new(symbol: String, entry_price: f64, qty: f64, params: StrategyParams) -> Self {
        Self::new_signed(TradeDirection::Long, symbol, entry_price, qty, params)
    }

    pub fn new_short(symbol: String, entry_price: f64, qty: f64, params: StrategyParams) -> Self {
        Self::new_signed(TradeDirection::Short, symbol, entry_price, qty, params)
    }

    pub fn new_signed(
        direction: TradeDirection,
        symbol: String,
        entry_price: f64,
        qty: f64,
        params: StrategyParams,
    ) -> Self {
        let entry_atr = entry_price * params.stop_loss_pct / 1.5;
        Self {
            symbol,
            direction,
            entry_price,
            qty,
            peak_price: entry_price,
            entry_atr,
            params,
            exit_stage: 0,
        }
    }

    /// Evaluates executable intrabar risk exits without consuming a signal bar.
    pub fn evaluate_intrabar_exit(&mut self, current_price: f64) -> Option<&'static str> {
        if !self.qty.is_finite()
            || !self.entry_price.is_finite()
            || !current_price.is_finite()
            || !self.entry_atr.is_finite()
            || self.qty <= 0.0
            || self.entry_price <= 0.0
            || current_price <= 0.0
        {
            return None;
        }

        if self.params.stop_loss_pct.is_finite() && self.entry_atr > 0.0 {
            let stop = match self.direction {
                TradeDirection::Long | TradeDirection::Combined => {
                    round_tick(self.entry_price - 1.5 * self.entry_atr)
                }
                TradeDirection::Short => round_tick(self.entry_price + 1.5 * self.entry_atr),
            };
            if (matches!(
                self.direction,
                TradeDirection::Long | TradeDirection::Combined
            ) && current_price <= stop)
                || (self.direction == TradeDirection::Short && current_price >= stop)
            {
                return Some("STOP_LOSS");
            }
        }

        if self.params.take_profit_pct.is_finite() && self.params.take_profit_pct > 0.0 {
            let effective_tp_pct = scale_tp_value(self.params.take_profit_pct);
            let target = match self.direction {
                TradeDirection::Long | TradeDirection::Combined => {
                    round_tick(self.entry_price * (1.0 + effective_tp_pct))
                }
                TradeDirection::Short => round_tick(self.entry_price * (1.0 - effective_tp_pct)),
            };
            if (matches!(
                self.direction,
                TradeDirection::Long | TradeDirection::Combined
            ) && current_price >= target)
                || (self.direction == TradeDirection::Short && current_price <= target)
            {
                return Some("TAKE_PROFIT");
            }
        }

        None
    }

    pub fn update_extreme(&mut self, price: f64) {
        if !price.is_finite() || price <= 0.0 {
            return;
        }
        self.peak_price = match self.direction {
            TradeDirection::Long | TradeDirection::Combined => self.peak_price.max(price),
            TradeDirection::Short => self.peak_price.min(price),
        };
    }

    /// Returns the executable underlying price for an intrabar risk trigger.
    /// The candle may continue past the trigger before it closes; using the
    /// close would introduce a directionally wrong fill, especially for
    /// long positions that touched profit and then rebounded.
    pub fn executable_exit_price(&self, reason: &str, trigger_price: f64) -> f64 {
        match reason {
            "STOP_LOSS" => match self.direction {
                TradeDirection::Long | TradeDirection::Combined => {
                    round_tick(self.entry_price - 1.5 * self.entry_atr)
                }
                TradeDirection::Short => round_tick(self.entry_price + 1.5 * self.entry_atr),
            },
            "TAKE_PROFIT" => {
                let effective_tp_pct = scale_tp_value(self.params.take_profit_pct);
                match self.direction {
                    TradeDirection::Long | TradeDirection::Combined => {
                        round_tick(self.entry_price * (1.0 + effective_tp_pct))
                    }
                    TradeDirection::Short => {
                        round_tick(self.entry_price * (1.0 - effective_tp_pct))
                    }
                }
            }
            _ => trigger_price,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn risk_tracker_scales_tp_to_70_percent_without_mutating_params() {
        let mut params = StrategyParams::default();
        params.take_profit_pct = 0.04; // 4% strategy TP -> 2.8% effective execution TP
        params.stop_loss_pct = 0.02;

        // Long: entry 100_000 -> 70% TP at 102_800.0 (not 104_000.0)
        let mut long_tracker =
            RiskTracker::new("BTCUSDT".into(), 100_000.0, 0.01, params.clone());
        assert_eq!(long_tracker.evaluate_intrabar_exit(102_799.9), None);
        assert_eq!(
            long_tracker.evaluate_intrabar_exit(102_800.0),
            Some("TAKE_PROFIT")
        );
        assert!((long_tracker.executable_exit_price("TAKE_PROFIT", 102_800.0) - 102_800.0).abs() < 1e-6);
        // Original strategy TP must remain unmutated (no compounding)
        assert!((long_tracker.params.take_profit_pct - 0.04).abs() < 1e-12);

        // Short: entry 100_000 -> 70% TP at 97_200.0 (not 96_000.0)
        let mut short_tracker =
            RiskTracker::new_short("BTCUSDT".into(), 100_000.0, 0.01, params);
        assert_eq!(short_tracker.evaluate_intrabar_exit(97_200.1), None);
        assert_eq!(
            short_tracker.evaluate_intrabar_exit(97_200.0),
            Some("TAKE_PROFIT")
        );
        assert!((short_tracker.executable_exit_price("TAKE_PROFIT", 97_200.0) - 97_200.0).abs() < 1e-6);
        assert!((short_tracker.params.take_profit_pct - 0.04).abs() < 1e-12);
    }

    #[test]
    fn paper_order_engine_places_tp1_at_70_percent() {
        let mut engine = PaperOrderEngine::default();
        engine.place_signed(
            TradeDirection::Long,
            "BTCUSDT",
            100_000.0,
            0.01,
            1_000.0,
            Some(0.04),
            1_000,
        );
        let tp = engine
            .orders
            .iter()
            .find(|o| matches!(o.kind, PaperOrderKind::Tp1Limit))
            .expect("TP1 order");
        assert!((tp.trigger_or_limit_price - 102_800.0).abs() < 1e-6);

        let mut short_engine = PaperOrderEngine::default();
        short_engine.place_signed(
            TradeDirection::Short,
            "BTCUSDT",
            100_000.0,
            0.01,
            1_000.0,
            Some(0.04),
            1_000,
        );
        let short_tp = short_engine
            .orders
            .iter()
            .find(|o| matches!(o.kind, PaperOrderKind::Tp1Limit))
            .expect("short TP1 order");
        assert!((short_tp.trigger_or_limit_price - 97_200.0).abs() < 1e-6);
    }
}
