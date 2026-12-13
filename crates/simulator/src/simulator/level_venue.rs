//! What the simulator does with a level venue's book messages and trades.
//! See `docs/concepts/simulator-fill-model/level-venues.md`.

use super::{LevelKey, LevelQueuePosition, OrderBookExchangeSimulator, QueueModel};
use crate::util::QTY_EPSILON;
use monte_core::{InternalOrderId, Side, Timestamp};
use monte_engine::BookSnapshot;
use monte_execution::FillLiquidity;
use monte_feed::BookUpdate;

/// Convert a fee-inclusive CLMM book or swap price to its pre-fee pool price.
///
/// Recorded `UNIV3`/`UNIV4` books and trades are net of the pool fee:
/// `bid_book = pool_price * (1 - fee)` and `ask_book = pool_price / (1 - fee)`.
/// De-grossing them into pre-fee pool prices lets `QueueModel::Clmm` match
/// resting limits (which live `ClmmExecutionVenue` places at pre-fee pool
/// ticks) and pay the `-fee` maker rebate exactly once without double-counting.
pub(super) fn clmm_degross_price(book_side: Side, price: f64, fee: f64) -> f64 {
    if fee <= 0.0 {
        return price;
    }
    match book_side {
        Side::Buy => price / (1.0 - fee),
        Side::Sell => price * (1.0 - fee),
    }
}

impl OrderBookExchangeSimulator {
    pub(super) fn clmm_fee_rate(&self) -> f64 {
        (self.config.fees.taker_bps() / 10_000.0).clamp(0.0, 0.9999)
    }

    fn capture_queue_before(&mut self) {
        self.fill_audit_queue_before = self.live_orders.iter().filter_map(|(id, order)| {
            order.level_queue.map(|q| (id.clone(), match q {
                LevelQueuePosition::InView { ahead, .. } => ahead,
                LevelQueuePosition::OutOfView => -1.0,
            }))
        }).collect();
    }

    /// A level venue's book image: each order of ours updates its place in
    /// its own level's queue. Levels without one are not looked at.
    pub(super) fn apply_level_image(&mut self, snapshot: &BookSnapshot) {
        self.fill_audit_context = "book".to_owned();
        self.capture_queue_before();
        if matches!(self.queue_model, QueueModel::Clmm) {
            let fee = self.clmm_fee_rate();
            let mut degrossed = snapshot.clone();
            for level in &mut degrossed.bids {
                level.price = clmm_degross_price(Side::Buy, level.price, fee);
            }
            for level in &mut degrossed.asks {
                level.price = clmm_degross_price(Side::Sell, level.price, fee);
            }
            self.level_book.apply_image(&degrossed);
        } else {
            self.level_book.apply_image(snapshot);
        }
        self.update_level_queues(snapshot.timestamp);
        self.fill_level_crosses(snapshot.timestamp);
        self.fill_audit_queue_before.clear();
    }

    /// A message from a level venue that sends changes to the levels that
    /// moved rather than images.
    pub(super) fn apply_level_changes(&mut self, timestamp: Timestamp, changes: &[BookUpdate]) {
        self.fill_audit_context = "book".to_owned();
        self.capture_queue_before();
        if matches!(self.queue_model, QueueModel::Clmm) {
            let fee = self.clmm_fee_rate();
            let degrossed: Vec<BookUpdate> = changes
                .iter()
                .map(|c| {
                    let mut u = c.clone();
                    u.price = clmm_degross_price(u.side, u.price, fee);
                    u
                })
                .collect();
            self.level_book.apply_changes(timestamp, &degrossed);
        } else {
            self.level_book.apply_changes(timestamp, changes);
        }
        self.update_level_queues(timestamp);
        self.fill_level_crosses(timestamp);
        self.fill_audit_queue_before.clear();
    }

    /// Each order of ours reads its level as the book now shows it. A level
    /// the message did not move reads as it did, and moves nothing.
    fn update_level_queues(&mut self, timestamp: Timestamp) {
        if !self.config.level_queue_cancels {
            return;
        }
        let exponent = self.config.level_cancel_ahead_exponent;
        let book_lead_ns = self.level_book.feed().book_lead_ns;
        for order in self.live_orders.values_mut() {
            let Some(position) = order.level_queue.as_mut() else {
                continue;
            };
            if let Some(quantity) = self
                .level_book
                .visible_quantity(LevelKey::new(order.side, order.price))
            {
                position.on_level(quantity, exponent, timestamp, book_lead_ns);
            }
        }
    }

    /// A book message showing the other side at or through the price of an
    /// order of ours fills it there, best price first: on the venue, the
    /// order resting there would have traded with ours on its way in rather
    /// than rest. It fills only what those levels hold, and takes that from
    /// them as our aggressive orders do, so a later message still showing it
    /// fills nothing more. Each order fills from the level nearest its price
    /// first, leaving the levels further through it to orders of ours that
    /// they cross and the nearer ones do not. A book whose own levels cross
    /// says nothing about which side is stale, so it fills nothing.
    ///
    /// On a venue whose feed has `crossing_spares_canceling` (Lighter), an
    /// order of ours with a cancel or modify already in flight is not filled
    /// this way. We were racing the other side's order, a post-only one the
    /// venue would have refused once it met ours. One we were not trying to
    /// move would have rested there to meet it, and fills.
    fn fill_level_crosses(&mut self, timestamp: Timestamp) {
        if !self.config.level_book_cross_fills || self.level_book.crosses_itself() {
            return;
        }
        let spare_canceling = self.level_book.feed().crossing_spares_canceling;
        for side in [Side::Buy, Side::Sell] {
            let crossed = self.orders_best_first(side, |order| {
                !(spare_canceling && self.cancel_in_flight(&order.local_order_id))
                    && self
                        .level_book
                        .nearest_level_crossing(side, order.price)
                        .is_some()
            });
            for (key, local_order_id) in crossed {
                while let Some(remaining) = self
                    .live_orders
                    .get(&local_order_id)
                    .map(|order| order.remaining_size)
                    && let Some((level, available)) =
                        self.level_book.nearest_level_crossing(side, key.price())
                {
                    let filled = self.fill_simulated_order(
                        timestamp,
                        &local_order_id,
                        key.price(),
                        available.min(remaining),
                        FillLiquidity::Passive,
                    );
                    if filled <= QTY_EPSILON {
                        break;
                    }
                    self.level_book.aggress(level, filled);
                }
            }
        }
    }

    /// Whether a cancel or modify of `local_order_id` has been sent and has
    /// not yet reached the venue.
    fn cancel_in_flight(&self, local_order_id: &InternalOrderId) -> bool {
        self.pending_cancels
            .iter()
            .any(|pending| &pending.cancel.local_order_id == local_order_id)
            || self
                .pending_replaces
                .iter()
                .any(|pending| &pending.replace.parent.local_order_id == local_order_id)
    }

    /// A trade on a level venue. A trade priced through orders of ours fills
    /// them best price first, up to the trade's quantity, and clears the
    /// quantity ahead of them: the venue's taker would have reached our
    /// better price, and taken what rested there, before the one it printed
    /// at. A trade at an order's price takes the quantity ahead of it first.
    pub(super) fn fill_level_trade(
        &mut self,
        timestamp: Timestamp,
        resting_side: Side,
        price: f64,
        quantity: f64,
    ) {
        self.fill_level_trade_origin(timestamp, timestamp, resting_side, price, quantity);
    }

    pub(super) fn fill_level_trade_origin(
        &mut self,
        timestamp: Timestamp,
        origin: Timestamp,
        resting_side: Side,
        price: f64,
        quantity: f64,
    ) {
        // Binance has printed trades with a zero price and size, which say
        // nothing about the book: taking them at face value would clear
        // every level priced better, which is all of one side.
        if !(price > 0.0 && quantity > 0.0) {
            return;
        }
        // Save the pre-print queue, before either through-level clearing or
        // at-price advancement. Never report the already-debited queue as "before".
        self.capture_queue_before();
        let crossed = self
            .orders_traded_through(resting_side, price)
            .into_iter()
            .filter(|(_, id)| {
                self.live_orders
                    .get(id)
                    .is_some_and(|o| o.accepted_timestamp <= origin)
            })
            .collect::<Vec<_>>();
        // The taker took these levels on its way to the price it printed at,
        // as `LevelBook::apply_trade` records for the levels themselves, so
        // nothing real is left ahead of an order of ours on them. This holds
        // whether or not the trade had the quantity left to fill the order.
        for (_, local_order_id) in &crossed {
            if let Some(order) = self.live_orders.get_mut(local_order_id)
                && let Some(position) = order.level_queue.as_mut()
            {
                *position = LevelQueuePosition::cleared();
            }
        }
        let mut remaining = quantity;
        for (key, local_order_id) in crossed {
            if remaining <= QTY_EPSILON {
                break;
            }
            remaining -= self.fill_simulated_order(
                timestamp,
                &local_order_id,
                key.price(),
                remaining,
                FillLiquidity::Passive,
            );
        }

        let key = LevelKey::new(resting_side, price);
        // On a venue whose book can lead its trades, the part of the trade
        // the book already showed is in the levels and queues as a cancel.
        let shown = if self.config.level_queue_cancels { self.level_book.take_shown_drop(timestamp, key, quantity) } else { 0.0 };
        let book_lead_ns = self.level_book.feed().book_lead_ns;
        let mut at_price = self
            .live_orders
            .iter()
            .filter(|(_, order)| {
                LevelKey::new(order.side, order.price) == key && order.accepted_timestamp <= origin
            })
            .map(|(local_order_id, order)| (order.sequence, local_order_id.clone()))
            .collect::<Vec<_>>();
        at_price.sort_by_key(|(sequence, _)| *sequence);
        // Each order's queue is real quantity only, so a trade that reaches
        // two of ours fills the earlier one first. What the trade filled
        // through above is not there to fill again.
        let mut filled = quantity - remaining;
        for (_, local_order_id) in at_price {
            let Some(reached) = self
                .live_orders
                .get_mut(&local_order_id)
                .and_then(|order| order.level_queue.as_mut())
                .map(|position| {
                    position.on_shown_trade(shown, timestamp, book_lead_ns)
                        + position.on_trade(quantity - shown)
                })
            else {
                continue;
            };
            filled += self.fill_simulated_order(
                timestamp,
                &local_order_id,
                price,
                reached.min(quantity) - filled,
                FillLiquidity::Passive,
            );
        }
        self.level_book
            .apply_trade(timestamp, resting_side, price, quantity - shown);
        self.fill_audit_queue_before.clear();
    }

    /// Walk the pre-fee CLMM tick levels for an IOC swap. The Aggressor's
    /// `limit_price` is fee-inclusive (matching live `ClmmExecutionVenue::submit_swap`),
    /// so convert it to a pre-fee pool limit before matching against the
    /// de-grossed `level_book`.
    pub(super) fn aggress_clmm_level(
        &mut self,
        side: Side,
        limit_price: f64,
        remaining_size: f64,
    ) -> Option<(f64, f64)> {
        let fee = self.clmm_fee_rate();
        let resting_side = match side {
            Side::Buy => Side::Sell,
            Side::Sell => Side::Buy,
        };
        let pre_fee_limit = clmm_degross_price(resting_side, limit_price, fee);
        self.level_book
            .next_crossed_level(side, pre_fee_limit)
            .map(|(key, available)| {
                let quantity = available.min(remaining_size);
                self.level_book.aggress(key, quantity);
                (quantity, key.price())
            })
    }
}
