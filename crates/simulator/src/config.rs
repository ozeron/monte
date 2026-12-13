use monte_core::Timestamp;
use monte_core::fees::{MAX_FEE_BPS, valid_fee_bps};
use monte_execution::FeeBps;
use std::{error::Error, fmt};

const NS_PER_MS: Timestamp = 1_000_000;

/// The default `level_cancel_ahead_exponent`: a cancel from the front tenth
/// of a level is a hundredth of the cancels, from the front half a quarter.
pub const DEFAULT_LEVEL_CANCEL_AHEAD_EXPONENT: f64 = 2.0;

/// The clock a simulator matches on. See "Venue Time" in
/// `docs/concepts/execution-and-simulator-semantics.md`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SimulatorClock {
    /// The recorder's receive time, the clock the strategy runs on. Request
    /// latencies run to the market data that shows the request's effect.
    #[default]
    Receive,
    /// The venue's own time on each update, when its matching engine handled
    /// the event. Request latencies run from the send to the venue stamping
    /// the request, and every response reaches the strategy
    /// `response_latency_ms` after the venue stamped it. Only where that is
    /// useful (`supports_venue_time`).
    Venue,
}

/// The market data a simulator is handed, and how far ahead of the
/// strategy: the key replay groups simulators by.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum SimulatorTimeline {
    /// Packets on receive time, through `lookahead_ns` past the strategy's
    /// time (`-fill_delta_vs_md_ms`, or 0).
    Receive { lookahead_ns: Timestamp },
    /// Updates on venue time, through the strategy's time: whatever the venue
    /// had done by then, received yet or not.
    Venue,
}

/// A Lighter account tier, which sets Lighter's matching-engine speed bumps
/// (added on top of the configured request latencies).
///
/// - `Premium` (default): `0 ms` post-only and cancel; `+140 ms` non-post-only
///   or IOC.
/// - `Standard` and `Plus`: `0 ms` post-only; `+300 ms` cancel and
///   non-post-only or IOC.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LighterAccountType {
    #[default]
    Premium,
    Standard,
    Plus,
}

impl LighterAccountType {
    pub const fn taker_speed_bump_ms(self) -> u64 {
        match self {
            Self::Premium => 140,
            Self::Standard | Self::Plus => 300,
        }
    }

    pub const fn cancel_speed_bump_ms(self) -> u64 {
        match self {
            Self::Premium => 0,
            Self::Standard | Self::Plus => 300,
        }
    }

    pub(crate) const fn taker_speed_bump_ns(self) -> Timestamp {
        self.taker_speed_bump_ms().saturating_mul(NS_PER_MS)
    }

    pub(crate) const fn cancel_speed_bump_ns(self) -> Timestamp {
        self.cancel_speed_bump_ms().saturating_mul(NS_PER_MS)
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct OrderBookExchangeSimulatorConfig {
    pub submit_latency_to_md_ms: u64,
    pub cancel_latency_to_md_ms: u64,
    pub modify_latency_to_md_ms: u64,
    pub fill_delta_vs_md_ms: i64,
    /// On a level venue, the share of a level's canceled quantity that was
    /// ahead of an order of ours is `(ahead / level) ^ exponent`. 1 spreads
    /// cancels evenly through the queue; above 1 puts them toward the back.
    /// See `docs/concepts/simulator-fill-model/level-venues.md`.
    pub level_cancel_ahead_exponent: f64,
    /// On a level venue, whether a book message showing the other side at or
    /// through a resting order of ours fills it (default `true`). `false` reads
    /// such a message as the order already gone: on a venue whose makers are
    /// post-only, the venue refuses a maker order that would meet ours, so the
    /// book shows one there only once ours has left. Trades still fill.
    pub level_book_cross_fills: bool,
    pub level_queue_cancels: bool,
    /// The fees each fill pays.
    pub fees: FeeBps,
    pub clock: SimulatorClock,
    /// On venue time, from the venue stamping a response to the strategy
    /// receiving it. Must be 0 on receive time.
    pub response_latency_ms: u64,
    /// Lighter only: the account tier whose speed bumps are added to request
    /// latencies. `None` defaults to `Premium` on Lighter; setting `Some(_)`
    /// on any other venue is rejected.
    pub lighter_account_type: Option<LighterAccountType>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct OrderBookExchangeSimulatorConfigError {
    kind: ConfigErrorKind,
}

#[derive(Clone, Debug, PartialEq)]
enum ConfigErrorKind {
    LatencyBelowLookahead {
        field: &'static str,
        latency_ms: u64,
        required_ms: u64,
        fill_delta_vs_md_ms: i64,
    },
    LevelCancelAheadExponent(f64),
    FillDeltaOnVenueClock(i64),
    ResponseLatencyOnReceiveClock(u64),
    Fee {
        field: &'static str,
        bps: f64,
    },
}

impl fmt::Display for OrderBookExchangeSimulatorConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            ConfigErrorKind::LatencyBelowLookahead {
                field,
                latency_ms,
                required_ms,
                fill_delta_vs_md_ms,
            } => write!(
                f,
                "{field} must be at least {required_ms} when fill_delta_vs_md_ms is \
                 {fill_delta_vs_md_ms}; got {latency_ms}"
            ),
            ConfigErrorKind::LevelCancelAheadExponent(exponent) => write!(
                f,
                "level_cancel_ahead_exponent must be positive and finite; got {exponent}"
            ),
            ConfigErrorKind::FillDeltaOnVenueClock(delta) => write!(
                f,
                "fill_delta_vs_md_ms must be 0 on venue time, where response_latency_ms \
                 times every response; got {delta}"
            ),
            ConfigErrorKind::ResponseLatencyOnReceiveClock(latency) => write!(
                f,
                "response_latency_ms is only for venue time; got {latency} on receive time"
            ),
            ConfigErrorKind::Fee { field, bps } => write!(
                f,
                "{field} must be finite bps below {MAX_FEE_BPS} in magnitude; got {bps}"
            ),
        }
    }
}

impl Error for OrderBookExchangeSimulatorConfigError {}

impl OrderBookExchangeSimulatorConfig {
    pub fn new(submit_latency_to_md_ms: u64, cancel_latency_to_md_ms: u64) -> Self {
        Self {
            submit_latency_to_md_ms,
            cancel_latency_to_md_ms,
            modify_latency_to_md_ms: cancel_latency_to_md_ms,
            fill_delta_vs_md_ms: 0,
            level_cancel_ahead_exponent: DEFAULT_LEVEL_CANCEL_AHEAD_EXPONENT,
            level_book_cross_fills: true,
            level_queue_cancels: true,
            fees: FeeBps::ZERO,
            clock: SimulatorClock::Receive,
            response_latency_ms: 0,
            lighter_account_type: None,
        }
    }

    /// Match on venue time, with responses reaching the strategy
    /// `response_latency_ms` after the venue stamps them.
    pub fn on_venue_time(mut self, response_latency_ms: u64) -> Self {
        self.clock = SimulatorClock::Venue;
        self.response_latency_ms = response_latency_ms;
        self
    }

    pub fn with_fees(mut self, fees: FeeBps) -> Self {
        self.fees = fees;
        self
    }

    pub fn with_level_cancel_ahead_exponent(mut self, exponent: f64) -> Self {
        self.level_cancel_ahead_exponent = exponent;
        self
    }

    pub fn with_level_book_cross_fills(mut self, enabled: bool) -> Self {
        self.level_book_cross_fills = enabled;
        self
    }

    pub fn with_fill_delta_vs_md_ms(mut self, fill_delta_vs_md_ms: i64) -> Self {
        self.fill_delta_vs_md_ms = fill_delta_vs_md_ms;
        self
    }

    pub fn with_modify_latency_to_md_ms(mut self, modify_latency_to_md_ms: u64) -> Self {
        self.modify_latency_to_md_ms = modify_latency_to_md_ms;
        self
    }

    pub fn with_lighter_account_type(mut self, account_type: LighterAccountType) -> Self {
        self.lighter_account_type = Some(account_type);
        self
    }

    pub fn validate(self) -> Result<(), OrderBookExchangeSimulatorConfigError> {
        let exponent = self.level_cancel_ahead_exponent;
        if !(exponent.is_finite() && exponent > 0.0) {
            return Err(OrderBookExchangeSimulatorConfigError {
                kind: ConfigErrorKind::LevelCancelAheadExponent(exponent),
            });
        }
        for (field, bps) in [
            ("maker fee", self.fees.maker_bps()),
            ("taker fee", self.fees.taker_bps()),
        ] {
            if !valid_fee_bps(bps) {
                return Err(OrderBookExchangeSimulatorConfigError {
                    kind: ConfigErrorKind::Fee { field, bps },
                });
            }
        }
        match self.clock {
            SimulatorClock::Venue if self.fill_delta_vs_md_ms != 0 => {
                return Err(OrderBookExchangeSimulatorConfigError {
                    kind: ConfigErrorKind::FillDeltaOnVenueClock(self.fill_delta_vs_md_ms),
                });
            }
            SimulatorClock::Receive if self.response_latency_ms != 0 => {
                return Err(OrderBookExchangeSimulatorConfigError {
                    kind: ConfigErrorKind::ResponseLatencyOnReceiveClock(self.response_latency_ms),
                });
            }
            _ => {}
        }
        let Some(required_ms) = self.negative_fill_delta_ms() else {
            return Ok(());
        };
        self.validate_latency(
            "submit_latency_to_md_ms",
            self.submit_latency_to_md_ms,
            required_ms,
        )?;
        self.validate_latency(
            "cancel_latency_to_md_ms",
            self.cancel_latency_to_md_ms,
            required_ms,
        )?;
        self.validate_latency(
            "modify_latency_to_md_ms",
            self.modify_latency_to_md_ms,
            required_ms,
        )?;
        Ok(())
    }

    pub(crate) fn assert_valid(self) {
        self.validate()
            .expect("invalid order book exchange simulator config");
    }

    pub fn timeline(self) -> SimulatorTimeline {
        match self.clock {
            SimulatorClock::Receive => SimulatorTimeline::Receive {
                lookahead_ns: self.fill_lookahead_ns(),
            },
            SimulatorClock::Venue => SimulatorTimeline::Venue,
        }
    }

    pub(crate) fn response_latency_ns(self) -> Timestamp {
        self.response_latency_ms.saturating_mul(NS_PER_MS)
    }

    pub(crate) fn fill_lookahead_ns(self) -> Timestamp {
        self.negative_fill_delta_ms()
            .unwrap_or(0)
            .saturating_mul(NS_PER_MS)
    }

    pub(crate) fn submit_latency_ns(self) -> Timestamp {
        self.submit_latency_to_md_ms.saturating_mul(NS_PER_MS)
    }

    pub(crate) fn cancel_latency_ns(self) -> Timestamp {
        self.cancel_latency_to_md_ms.saturating_mul(NS_PER_MS)
    }

    pub(crate) fn modify_latency_ns(self) -> Timestamp {
        self.modify_latency_to_md_ms.saturating_mul(NS_PER_MS)
    }

    pub(crate) fn fill_visible_timestamp(self, timestamp: Timestamp) -> Timestamp {
        let delta_ns = self.fill_delta_vs_md_ms.saturating_mul(NS_PER_MS as i64);
        if delta_ns >= 0 {
            timestamp.saturating_add(delta_ns as u64)
        } else {
            timestamp.saturating_sub(delta_ns.unsigned_abs())
        }
    }

    fn validate_latency(
        self,
        field: &'static str,
        latency_ms: u64,
        required_ms: u64,
    ) -> Result<(), OrderBookExchangeSimulatorConfigError> {
        if latency_ms >= required_ms {
            return Ok(());
        }
        Err(OrderBookExchangeSimulatorConfigError {
            kind: ConfigErrorKind::LatencyBelowLookahead {
                field,
                latency_ms,
                required_ms,
                fill_delta_vs_md_ms: self.fill_delta_vs_md_ms,
            },
        })
    }

    fn negative_fill_delta_ms(self) -> Option<u64> {
        (self.fill_delta_vs_md_ms < 0).then(|| self.fill_delta_vs_md_ms.unsigned_abs())
    }
}
