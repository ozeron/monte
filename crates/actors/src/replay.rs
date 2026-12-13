//! `ReplayOrders`: rests a recorded list of limit orders at their recorded
//! times, so a recorded live order stream can be run through the simulator and
//! its simulated fills compared with the real ones.
//!
//! - Its valuation must be the `Now` signal: the actor reads the event time
//!   from it and never prices from it.
//! - A row is submitted once, at the first callback at or after its `on_ns`
//!   (skipped if its `off_ns` has already passed), and never again, after a
//!   fill, a cancel, or a reject.
//! - A resting order is canceled at the first callback at or after its row's
//!   `off_ns`.
//! - Position limits and skew do not apply: the replay neither invents nor
//!   drops orders.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::path::Path;

use monte_core::{ActorId, InternalOrderId, Side};

use crate::{Actor, ActorContext, ActorOrderEvent, ActorOrderStatus, ActorParams, OrderIntent};

/// One recorded order: rests from `on_ns` until `off_ns` (never if `None`).
#[derive(Clone, Debug, PartialEq)]
pub struct ReplayRow {
    pub leg_id: String,
    pub on_ns: u64,
    pub off_ns: Option<u64>,
    pub side: Side,
    pub price: f64,
    pub quantity: f64,
}

#[derive(Debug, Default)]
struct ReplayState {
    /// Rows before this index are done: submitted or skipped.
    next: usize,
    /// Submitted rows not yet tied to an order, oldest first.
    /// Each order of ours and the row it replays.
    bound: HashMap<InternalOrderId, usize>,
    /// Orders already sent a cancel.
    cancel_sent: HashSet<InternalOrderId>,
}

pub struct ReplayOrders {
    params: ActorParams,
    rows: Vec<ReplayRow>,
    post_only: bool,
    state: RefCell<ReplayState>,
}

impl ReplayOrders {
    /// Rows are sorted by `on_ns`; ties keep their file order.
    pub fn new(params: ActorParams, mut rows: Vec<ReplayRow>, post_only: bool) -> Self {
        rows.sort_by_key(|row| row.on_ns);
        Self {
            params,
            rows,
            post_only,
            state: RefCell::new(ReplayState::default()),
        }
    }

    /// Reads a CSV with the header `on_ns,off_ns,side,price,quantity`: `side`
    /// is `BUY` or `SELL`, `off_ns` may be empty.
    pub fn from_csv(params: ActorParams, path: &Path, post_only: bool) -> Result<Self, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|err| format!("cannot read {}: {err}", path.display()))?;
        Ok(Self::new(params, parse_rows(&text)?, post_only))
    }

    pub fn rows(&self) -> &[ReplayRow] {
        &self.rows
    }

    /// Bind by the explicit leg tag allocated synchronously with the submit.
    fn bind_resting(&self, ctx: &ActorContext, state: &mut ReplayState) {
        for order in ctx.resting_orders.iter() {
            if state.bound.contains_key(&order.internal_order_id) {
                continue;
            }
            let row = self.row_for_id(&order.internal_order_id);
            state.bound.insert(order.internal_order_id.clone(), row);
        }
    }

    fn row_for_id(&self, id: &InternalOrderId) -> usize {
        let leg = id
            .as_str()
            .split('|')
            .find_map(|s| s.strip_prefix("leg="))
            .expect("ReplayOrders requires an explicit leg ID");
        self.rows
            .iter()
            .position(|row| row.leg_id == leg)
            .expect("unknown replay leg ID")
    }
}

impl Actor for ReplayOrders {
    fn id(&self) -> &ActorId {
        &self.params.id
    }

    fn on_signal_update(&self, ctx: &ActorContext) -> Vec<OrderIntent> {
        let Some(now) = ctx.fair_value_number() else {
            return Vec::new();
        };
        // `Now` in an f64: a multiple of 256 ns.
        let now = now as u64;
        let mut state = self.state.borrow_mut();
        self.bind_resting(ctx, &mut state);
        let mut intents = Vec::new();

        if !ctx.mode.allows_only_cancels() {
            while let Some(row) = self.rows.get(state.next) {
                if row.on_ns > now {
                    break;
                }
                if ctx.submits_muted_on(row.side) {
                    // Wait, keeping the file order, rather than drop the row.
                    break;
                }
                state.next += 1;
                if row.off_ns.is_some_and(|off_ns| off_ns <= now) {
                    continue;
                }
                intents.push(OrderIntent::SubmitLimit {
                    leg_id: Some(row.leg_id.clone()),
                    actor_id: self.params.id.clone(),
                    instrument: self.params.instrument.clone(),
                    side: row.side,
                    price: row.price,
                    quantity: row.quantity,
                    post_only: self.post_only,
                });
            }
        }

        for order in ctx.resting_orders.iter() {
            let cancelable = order.status == ActorOrderStatus::Resting
                || (order.status == ActorOrderStatus::PendingSubmit
                    && ctx.can_cancel_pending_submit);
            if !cancelable {
                continue;
            }
            let Some(&row) = state.bound.get(&order.internal_order_id) else {
                continue;
            };
            if self.rows[row].off_ns.is_some_and(|off_ns| off_ns <= now)
                && state.cancel_sent.insert(order.internal_order_id.clone())
            {
                intents.push(OrderIntent::CancelOrder {
                    actor_id: self.params.id.clone(),
                    instrument: self.params.instrument.clone(),
                    internal_order_id: order.internal_order_id.clone(),
                });
            }
        }
        intents
    }

    fn on_signal_valid_update(&self, ctx: &ActorContext) -> Vec<OrderIntent> {
        self.on_signal_update(ctx)
    }

    /// Ties an order that never showed as resting (a reject, say) to the
    /// oldest submitted row on its side, so a later order at the same price
    /// does not inherit that row.
    fn on_order_event(&self, ctx: &ActorContext, event: &ActorOrderEvent) -> Vec<OrderIntent> {
        let mut state = self.state.borrow_mut();
        self.bind_resting(ctx, &mut state);
        let row = self.row_for_id(&event.internal_order_id);
        state.bound.insert(event.internal_order_id.clone(), row);
        Vec::new()
    }
}

fn parse_rows(text: &str) -> Result<Vec<ReplayRow>, String> {
    const HEADER: &str = "leg_id,on_ns,off_ns,side,price,quantity";
    let mut lines = text.lines().enumerate();
    match lines.next() {
        Some((_, header)) if header.trim() == HEADER => {}
        _ => return Err(format!("the first line must be `{HEADER}`")),
    }
    let mut rows = Vec::new();
    for (index, line) in lines {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let at = |message: &str| format!("line {}: {message}", index + 1);
        let cells: Vec<&str> = line.split(',').map(str::trim).collect();
        let [leg_id, on_ns, off_ns, side, price, quantity] = cells[..] else {
            return Err(at("expected 6 columns"));
        };
        let on_ns = on_ns.parse::<u64>().map_err(|_| at("on_ns is not a u64"))?;
        let off_ns = match off_ns {
            "" => None,
            value => Some(
                value
                    .parse::<u64>()
                    .map_err(|_| at("off_ns is not a u64"))?,
            ),
        };
        let side = match side {
            "BUY" => Side::Buy,
            "SELL" => Side::Sell,
            _ => return Err(at("side must be BUY or SELL")),
        };
        let price = price
            .parse::<f64>()
            .map_err(|_| at("price is not a number"))?;
        let quantity = quantity
            .parse::<f64>()
            .map_err(|_| at("quantity is not a number"))?;
        if !(price.is_finite() && price > 0.0 && quantity.is_finite() && quantity > 0.0) {
            return Err(at("price and quantity must be positive"));
        }
        if off_ns.is_some_and(|off_ns| off_ns < on_ns) {
            return Err(at("off_ns is before on_ns"));
        }
        if leg_id.is_empty()
            || leg_id.contains('|')
            || rows.iter().any(|r: &ReplayRow| r.leg_id == leg_id)
        {
            return Err(at("empty, invalid or duplicate leg_id"));
        }
        rows.push(ReplayRow {
            leg_id: leg_id.to_owned(),
            on_ns,
            off_ns,
            side,
            price,
            quantity,
        });
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ActorContext, ActorOrderEventKind, InFlightIoc, IterationLimits, OrderSizeRules,
        RestingOrder, StrategyMode,
    };
    use monte_core::{BookEvent, InstrumentId};
    use monte_signals::{SignalSnapshot, SignalValue};
    use std::borrow::Cow;

    fn params() -> ActorParams {
        ActorParams {
            id: ActorId::from("ReplayOrders:test"),
            instrument: InstrumentId::from("LIGHTER.SOXLUSDCP"),
            quantity: 1.0,
            limits: IterationLimits::quoter(1e9, 1e9, 0.0),
            baseline_edge_bps: 0.0,
            prop_skew_entry: 0.0,
            prop_skew_exit: 0.0,
            global_skew: None,
        }
    }

    fn ctx(now: u64, resting: Vec<RestingOrder>) -> ActorContext<'static> {
        ActorContext {
            instrument_position: 0.0,
            global_position: None,
            mode: StrategyMode::Normal,
            fair_value: SignalSnapshot {
                value: SignalValue::Integer(i128::from(now)),
                is_valid: true,
            },
            bid_fair_value: None,
            ask_fair_value: None,
            book: Cow::Owned(BookEvent::new("LIGHTER.SOXLUSDCP", vec![], vec![])),
            tick_size: 0.01,
            order_rules: OrderSizeRules::default(),
            can_cancel_pending_submit: false,
            resting_orders: Cow::Owned(resting),
            in_flight_ioc: InFlightIoc::default(),
            submits_muted: false,
            side_submits_muted: [false, false],
        }
    }

    fn resting(id: &str, side: Side, price: f64, status: ActorOrderStatus) -> RestingOrder {
        RestingOrder {
            internal_order_id: InternalOrderId::from(format!(
                "test|leg={}|1",
                if id == "o3" { "c" } else { "a" }
            )),
            side,
            price,
            quantity: 1.0,
            status,
            parent_internal_order_id: None,
        }
    }

    fn actor() -> ReplayOrders {
        let csv = "leg_id,on_ns,off_ns,side,price,quantity\n\
                   a,100,500,BUY,10.00,1\n\
                   b,200,,SELL,10.05,2\n\
                   c,300,350,BUY,9.99,1\n";
        ReplayOrders::new(params(), parse_rows(csv).unwrap(), true)
    }

    fn submits(intents: &[OrderIntent]) -> Vec<(Side, f64)> {
        intents
            .iter()
            .filter_map(|intent| match intent {
                OrderIntent::SubmitLimit { side, price, .. } => Some((*side, *price)),
                _ => None,
            })
            .collect()
    }

    fn cancels(intents: &[OrderIntent]) -> Vec<String> {
        intents
            .iter()
            .filter_map(|intent| match intent {
                OrderIntent::CancelOrder {
                    internal_order_id, ..
                } => Some(internal_order_id.to_string()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn parses_and_rejects_bad_rows() {
        assert_eq!(actor().rows().len(), 3);
        assert!(parse_rows("a,b\n").is_err());
        assert!(parse_rows("leg_id,on_ns,off_ns,side,price,quantity\na,5,4,BUY,1,1\n").is_err());
        assert!(parse_rows("leg_id,on_ns,off_ns,side,price,quantity\na,5,,HOLD,1,1\n").is_err());
    }

    #[test]
    fn duplicate_leg_ids_refuse() {
        assert!(parse_rows("leg_id,on_ns,off_ns,side,price,quantity\na,1,2,BUY,1,1\na,3,4,BUY,1,1\n").is_err());
    }

    #[test]
    fn submits_each_row_once_when_due() {
        let actor = actor();
        assert!(submits(&actor.on_signal_update(&ctx(50, vec![]))).is_empty());
        assert_eq!(
            submits(&actor.on_signal_update(&ctx(250, vec![]))),
            vec![(Side::Buy, 10.00), (Side::Sell, 10.05)]
        );
        // Due rows are never sent again, even with nothing resting.
        assert!(submits(&actor.on_signal_update(&ctx(260, vec![]))).is_empty());
    }

    #[test]
    fn skips_a_row_whose_off_time_has_passed() {
        let actor = actor();
        actor.on_signal_update(&ctx(250, vec![]));
        // The 300..350 row is first seen at 400: never submitted.
        assert!(submits(&actor.on_signal_update(&ctx(400, vec![]))).is_empty());
    }

    #[test]
    fn cancels_at_off_time_once() {
        let actor = actor();
        actor.on_signal_update(&ctx(150, vec![]));
        let bid = resting("o1", Side::Buy, 10.00, ActorOrderStatus::Resting);
        assert!(cancels(&actor.on_signal_update(&ctx(400, vec![bid.clone()]))).is_empty());
        assert_eq!(
            cancels(&actor.on_signal_update(&ctx(500, vec![bid.clone()]))),
            vec!["test|leg=a|1"]
        );
        assert!(cancels(&actor.on_signal_update(&ctx(600, vec![bid]))).is_empty());
    }

    #[test]
    fn does_not_resubmit_after_a_full_fill() {
        let actor = actor();
        actor.on_signal_update(&ctx(150, vec![]));
        let bid = resting("o1", Side::Buy, 10.00, ActorOrderStatus::Resting);
        actor.on_signal_update(&ctx(160, vec![bid]));
        // Filled and gone before its off time: nothing is sent again.
        let intents = actor.on_signal_update(&ctx(170, vec![]));
        assert!(intents.is_empty());
    }

    #[test]
    fn a_reject_takes_its_row_so_a_later_order_gets_its_own() {
        let actor = actor();
        actor.on_signal_update(&ctx(150, vec![]));
        let event = ActorOrderEvent {
            timestamp: 151,
            internal_order_id: InternalOrderId::from("test|leg=a|1"),
            actor_id: ActorId::from("ReplayOrders:test"),
            instrument: InstrumentId::from("LIGHTER.SOXLUSDCP"),
            side: Side::Buy,
            status: ActorOrderStatus::Rejected,
            remaining_quantity: 1.0,
            filled_quantity: 0.0,
            event: ActorOrderEventKind::Rejected {
                reason: "post only would cross".to_owned(),
            },
        };
        actor.on_order_event(&ctx(151, vec![]), &event);
        // The 9.99 bid of the third row binds to its own row and cancels at 350.
        actor.on_signal_update(&ctx(300, vec![]));
        let bid = resting("o3", Side::Buy, 9.99, ActorOrderStatus::Resting);
        actor.on_signal_update(&ctx(320, vec![bid.clone()]));
        assert_eq!(
            cancels(&actor.on_signal_update(&ctx(360, vec![bid]))),
            vec!["test|leg=c|1"]
        );
    }
}
