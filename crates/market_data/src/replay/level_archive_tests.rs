use super::*;

fn level(price: f64, size: f64) -> Level {
    Level { price, size }
}

fn updates(kind: LevelEventKind) -> Vec<MarketDataUpdate> {
    LevelEvent {
        timestamp_ns: 1,
        venue_timestamp_ns: None,
        kind,
    }
    .into_updates(InstrumentId::from("TEST.MONUSD"))
    .unwrap()
}

#[test]
fn snapshot_replays_as_the_venue_sent_it() {
    let updates = updates(LevelEventKind::Snapshot {
        bids: vec![level(99.0, 2.0), level(100.0, 1.0)],
        asks: vec![level(102.0, 4.0), level(101.0, 3.0)],
    });
    let snapshot = updates[0]
        .as_book_snapshot()
        .unwrap_or_else(|| panic!("expected snapshot, got {:?}", updates[0]));
    // As live: aggregate levels in the venue's order, which the feed sorts.
    assert_eq!(
        snapshot.bids,
        vec![
            FeedBookLevel::aggregate(99.0, 2.0),
            FeedBookLevel::aggregate(100.0, 1.0)
        ]
    );
    assert_eq!(
        snapshot.asks,
        vec![
            FeedBookLevel::aggregate(102.0, 4.0),
            FeedBookLevel::aggregate(101.0, 3.0)
        ]
    );
}

#[test]
fn l2_update_replays_the_quantity_after_and_nothing_else() {
    let updates = updates(LevelEventKind::L2Update {
        changes: vec![
            LevelChange {
                side: Side::Buy,
                price: 99.0,
                size: 5.0,
            },
            LevelChange {
                side: Side::Sell,
                price: 102.0,
                size: 0.0,
            },
        ],
    });
    assert_eq!(updates.len(), 1);
    assert_eq!(
        updates[0].as_multi_level_book_update().unwrap().updates,
        vec![
            BookUpdate::new(1, Side::Buy, 99.0, 0.0, 5.0),
            BookUpdate::new(1, Side::Sell, 102.0, 0.0, 0.0),
        ]
    );
}

#[test]
fn l2_update_with_no_changes_emits_no_updates() {
    assert!(
        updates(LevelEventKind::L2Update {
            changes: Vec::new(),
        })
        .is_empty()
    );
}

#[test]
fn trade_with_no_price_or_size_emits_no_updates() {
    assert!(
        updates(LevelEventKind::Trade {
            trade_id: None,
            side: Side::Buy,
            price: 0.0,
            size: 0.0,
            book_trade: true,
        })
        .is_empty()
    );
}

#[test]
fn trade_that_did_not_print_on_the_book_emits_no_updates() {
    assert!(
        updates(LevelEventKind::Trade {
            trade_id: None,
            side: Side::Buy,
            price: 101.0,
            size: 3.0,
            book_trade: false,
        })
        .is_empty()
    );
}

#[test]
fn an_archived_trade_type_decides_whether_a_trade_printed() {
    let book_trade = |kind: Option<&str>| {
        let payload = ArchivedPayload::Trade {
            trade_id: None,
            side: ArchivedSide::Buy,
            price: 101.0,
            size: 3.0,
            trade_type: kind.map(archived_trade_type),
        };
        match event_kind(&archive(ArchivedTradeSide::Aggressor), &payload) {
            LevelEventKind::Trade { book_trade, .. } => book_trade,
            _ => panic!("expected a trade"),
        }
    };
    // An archive from before the recorder wrote a trade type.
    assert!(book_trade(None));
    assert!(book_trade(Some("MARKET")));
    assert!(!book_trade(Some("NA")));
    assert!(!book_trade(Some("INSURANCE_FUND")));
    assert!(!book_trade(Some("ADL")));
}

#[test]
fn a_venue_with_no_book_trade_type_keeps_every_trade() {
    // Lighter archives `tradeType` values such as `liquidation`; reading one
    // as Binance's would drop the trade.
    let payload = ArchivedPayload::Trade {
            trade_id: None,
        side: ArchivedSide::Buy,
        price: 101.0,
        size: 3.0,
        trade_type: Some(archived_trade_type("liquidation")),
    };
    match event_kind(&archive_without_a_book_trade_type(), &payload) {
        LevelEventKind::Trade { book_trade, .. } => assert!(book_trade),
        other => panic!("expected a trade, got {other:?}"),
    }
}

#[test]
fn a_trade_type_too_long_to_hold_inline_matches_nothing() {
    assert!(!archived_trade_type(&"M".repeat(64)).matches("MARKET"));
    assert!(!archived_trade_type(&"MARKET".repeat(8)).matches("MARKET"));
}

/// An archived trade type as the Avro decoder hands it over: an Avro string.
fn archived_trade_type(kind: &str) -> ArchivedTradeType {
    let value: serde::de::value::StrDeserializer<'_, serde::de::value::Error> =
        serde::de::IntoDeserializer::into_deserializer(kind);
    ArchivedTradeType::deserialize(value).unwrap()
}

fn trade(side: ArchivedSide) -> ArchivedPayload {
    ArchivedPayload::Trade {
            trade_id: None,
        side,
        price: 101.0,
        size: 3.0,
        trade_type: None,
    }
}

fn archive(trade_side: ArchivedTradeSide) -> LevelArchive {
    LevelArchive {
        trade_side,
        book_trade_type: Some("MARKET"),
        seeds_from_snapshot: false,
    }
}

/// A venue whose archived `tradeType` says nothing about whether the trade
/// printed on the book, as Lighter's does not.
fn archive_without_a_book_trade_type() -> LevelArchive {
    LevelArchive {
        trade_side: ArchivedTradeSide::Aggressor,
        book_trade_type: None,
        seeds_from_snapshot: false,
    }
}

#[test]
fn trade_keeps_an_archived_aggressor_side() {
    let kind = event_kind(
        &archive(ArchivedTradeSide::Aggressor),
        &trade(ArchivedSide::Sell),
    );
    assert!(matches!(
        kind,
        LevelEventKind::Trade {
            trade_id: None,
            side: Side::Sell,
            price: 101.0,
            size: 3.0,
            book_trade: true,
        }
    ));
}

#[test]
fn trade_inverts_an_archived_maker_side() {
    // A resting sell was lifted: the aggressor bought.
    let kind = event_kind(
        &archive(ArchivedTradeSide::Maker),
        &trade(ArchivedSide::Sell),
    );
    assert!(matches!(
        kind,
        LevelEventKind::Trade {
            trade_id: None,
            side: Side::Buy,
            ..
        }
    ));
    let kind = event_kind(
        &archive(ArchivedTradeSide::Maker),
        &trade(ArchivedSide::Buy),
    );
    assert!(matches!(
        kind,
        LevelEventKind::Trade {
            trade_id: None,
            side: Side::Sell,
            ..
        }
    ));
}

#[test]
fn updates_carry_the_venue_time_of_their_row() {
    let updates = LevelEvent {
        timestamp_ns: 10,
        venue_timestamp_ns: Some(7),
        kind: LevelEventKind::L2Update {
            changes: vec![LevelChange {
                side: Side::Buy,
                price: 100.0,
                size: 1.0,
            }],
        },
    }
    .into_updates(InstrumentId::from("TEST.MONUSD"))
    .unwrap();
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].timestamp(), 10);
    assert_eq!(updates[0].header.venue_timestamp_ns, Some(7));
}

/// A recorder writes its receive time as the venue time when the venue sent
/// none, as on its own minute images.
#[test]
fn a_venue_time_equal_to_the_receive_time_is_no_venue_time() {
    assert_eq!(super::super::venue_time(5, 5), None);
    assert_eq!(super::super::venue_time(4, 5), Some(4));
    assert_eq!(super::super::venue_time(6, 5), Some(6));
}
