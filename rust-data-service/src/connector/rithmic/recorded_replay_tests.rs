use super::{
    codec, front_month,
    ledger::{self, AccountIdentity, AccountListEvent, OrderSnapshotEvent, PnlSnapshotEvent},
    market::{self, MarketDataEvent},
    order::{self, TradeRouteEvent},
    order_command::OrderAck,
    order_event::{notification_is_snapshot, OrderEvent},
    order_pending::{Pending, SubmitKind},
    order_runtime::handle_payload,
    protocol,
};
use anyhow::Result;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{json, Value};
use std::{
    sync::mpsc,
    time::{Duration, Instant},
};

const RECORDED: &str = include_str!("recorded/trade1.jsonl");
const GOLDEN_EVENTS: &str =
    include_str!("../../../../python-strategy/tests/fixtures/rithmic_trade1_order_events.json");
const KEY: &str = "replay";

struct Recorded {
    plant: String,
    template_id: i32,
    payload: Vec<u8>,
}

fn recorded() -> Vec<Recorded> {
    RECORDED
        .lines()
        .map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            let hex = row["payload_hex"].as_str().unwrap();
            Recorded {
                plant: row["plant"].as_str().unwrap().to_string(),
                template_id: row["template_id"].as_i64().unwrap() as i32,
                payload: (0..hex.len())
                    .step_by(2)
                    .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
                    .collect(),
            }
        })
        .collect()
}

fn payloads(template_id: i32) -> Vec<Vec<u8>> {
    let rows: Vec<_> = recorded()
        .into_iter()
        .filter(|row| row.template_id == template_id)
        .map(|row| row.payload)
        .collect();
    assert!(!rows.is_empty(), "no recorded template {template_id}");
    rows
}

fn account() -> AccountIdentity {
    AccountIdentity {
        fcm_id: "FCM".to_string(),
        ib_id: "IB".to_string(),
        account_id: "ACCOUNT".to_string(),
    }
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

fn submit(client_order_id: &str) -> (Option<Pending>, mpsc::Receiver<Result<OrderAck>>) {
    let (reply, receiver) = mpsc::sync_channel(1);
    let pending = Pending::Submit {
        kind: SubmitKind::Plain,
        request_key: KEY.to_string(),
        client_order_id: client_order_id.to_string(),
        basket_id: None,
        deadline: deadline(),
        reply,
    };
    (Some(pending), receiver)
}

fn order_messages_from_first_submit() -> Vec<Vec<u8>> {
    recorded()
        .into_iter()
        .skip_while(|row| row.template_id != 313)
        .filter(|row| row.plant == "ORDER" && [313, 317, 321, 351, 352].contains(&row.template_id))
        .map(|row| row.payload)
        .collect()
}

fn live_notifications() -> Vec<protocol::ExchangeOrderNotification> {
    payloads(352)
        .iter()
        .map(|payload| codec::decode::<protocol::ExchangeOrderNotification>(payload).unwrap())
        .filter(|event| event.is_snapshot != Some(true))
        .collect()
}

fn replay(payloads: &[Vec<u8>]) -> Result<Vec<OrderEvent>> {
    let (sender, receiver) = mpsc::channel();
    let mut pending = None;
    for payload in payloads {
        handle_payload(payload.clone(), &account(), &mut pending, &sender)?;
    }
    drop(sender);
    receiver.into_iter().collect()
}

fn text(value: Option<Decimal>) -> Option<String> {
    value.map(|value| value.to_string())
}

fn event_json(event: OrderEvent) -> Value {
    json!({
        "account_id": event.account.account_id,
        "client_order_id": event.client_order_id,
        "window_name": event.window_name,
        "originator_window_name": event.originator_window_name,
        "basket_id": event.basket_id,
        "original_basket_id": event.original_basket_id,
        "linked_basket_ids": event.linked_basket_ids,
        "exchange_order_id": event.exchange_order_id,
        "exchange": event.exchange,
        "symbol": event.symbol,
        "status": event.status,
        "raw_status": event.raw_status,
        "notification_type": event.notification_type,
        "transaction_type": match event.transaction_type {
            ledger::TransactionType::Buy => "BUY",
            ledger::TransactionType::Sell => "SELL",
            ledger::TransactionType::ShortSell => "SHORT_SELL",
        },
        "quantity": text(event.quantity),
        "unfilled_quantity": text(event.unfilled_quantity),
        "price": text(event.price),
        "trigger_price": text(event.trigger_price),
        "price_type": event.price_type,
        "bracket_type": event.bracket_type,
        "last_fill_quantity": text(event.last_fill_quantity),
        "last_fill_price": text(event.last_fill_price),
        "cumulative_filled_quantity": text(event.cumulative_filled_quantity),
        "cumulative_average_price": text(event.cumulative_average_price),
        "timestamp_ms": event.timestamp_ms,
    })
}

#[test]
fn recorded_order_flow_acks_cancels_and_fills_in_wire_order() {
    let (events, receiver) = mpsc::channel();
    let (mut pending, limit_ack) = submit("client-1");
    let (cancel_reply, cancelled) = mpsc::sync_channel(1);
    let mut cancel_reply = Some(cancel_reply);
    let mut acks = Vec::new();
    let mut waiting = vec!["client-3", "client-2"];
    let mut current = Some(limit_ack);
    let (lookup_reply, found) = mpsc::sync_channel(1);
    let mut lookup_reply = Some(lookup_reply);

    for payload in order_messages_from_first_submit() {
        let template_id = codec::template_id(&payload).unwrap();
        if template_id == 317 && pending.is_none() {
            if let Some(reply) = cancel_reply.take() {
                pending = Some(Pending::Cancel {
                    request_key: KEY.to_string(),
                    basket_id: "basket-1".to_string(),
                    response_accepted: false,
                    terminal_seen: false,
                    deadline: deadline(),
                    reply,
                });
            }
        }
        if template_id == 313 && pending.is_none() {
            if let Some(client_order_id) = waiting.pop() {
                let (next, receiver) = submit(client_order_id);
                pending = next;
                current = Some(receiver);
            }
        }
        let is_snapshot = template_id == 352 && notification_is_snapshot(&payload).unwrap();
        if is_snapshot && pending.is_none() {
            pending = lookup_reply.take().map(|reply| Pending::Lookup {
                request_key: KEY.to_string(),
                client_order_id: "client-2".to_string(),
                exchange: "CME".to_string(),
                symbol: "MNQH7".to_string(),
                matches: Vec::new(),
                deadline: deadline(),
                reply,
            });
        }
        handle_payload(payload, &account(), &mut pending, &events).unwrap();
        if let Some(Ok(ack)) = current.as_ref().map(|receiver| receiver.try_recv()) {
            acks.push(ack.unwrap());
            current = None;
        }
    }

    assert!(pending.is_none());
    cancelled.try_recv().unwrap().unwrap();
    let found = found.try_recv().unwrap().unwrap().unwrap();
    assert_eq!(found.basket_id, "basket-2");
    assert_eq!(found.average_fill_price, Some(dec!(28097.5)));
    assert_eq!(
        acks.iter()
            .map(|ack| (ack.client_order_id.as_str(), ack.basket_id.as_str()))
            .collect::<Vec<_>>(),
        [
            ("client-1", "basket-1"),
            ("client-2", "basket-2"),
            ("client-3", "basket-3")
        ]
    );
    drop(events);
    let events: Vec<_> = receiver.into_iter().map(Result::unwrap).collect();
    assert_eq!(events.len(), 6);
}

#[test]
fn recorded_order_events_match_the_values_the_python_test_consumes() {
    let live: Vec<_> = live_notifications()
        .iter()
        .map(|event| codec::encode(event).unwrap())
        .collect();
    let actual: Vec<_> = replay(&live).unwrap().into_iter().map(event_json).collect();
    let expected: Vec<Value> = serde_json::from_str(GOLDEN_EVENTS).unwrap();
    assert_eq!(
        actual,
        expected,
        "{}",
        serde_json::to_string_pretty(&actual).unwrap()
    );
}

#[test]
fn recorded_open_order_snapshot_reports_terminal_orders() {
    let snapshots: Vec<_> = payloads(352)
        .iter()
        .filter(|payload| {
            codec::decode::<protocol::ExchangeOrderNotification>(payload)
                .unwrap()
                .is_snapshot
                == Some(true)
        })
        .map(|payload| {
            match ledger::decode_order_snapshot_event(payload, KEY, &account()).unwrap() {
                OrderSnapshotEvent::Snapshot(order) => (
                    order.client_order_id.unwrap(),
                    order.status,
                    order.quantity,
                    order.filled_quantity,
                    order.average_fill_price,
                    order.price,
                ),
                other => panic!("unexpected snapshot event {other:?}"),
            }
        })
        .collect();
    let complete = "complete".to_string();
    assert_eq!(
        snapshots,
        [
            (
                "client-3".to_string(),
                complete.clone(),
                dec!(1),
                Some(dec!(1)),
                Some(dec!(28096)),
                None
            ),
            (
                "client-2".to_string(),
                complete.clone(),
                dec!(1),
                Some(dec!(1)),
                Some(dec!(28097.5)),
                None
            ),
            (
                "client-1".to_string(),
                complete,
                dec!(1),
                Some(dec!(0)),
                None,
                Some(dec!(27997))
            ),
        ]
    );
    for payload in payloads(321) {
        assert!(matches!(
            ledger::decode_order_snapshot_event(&payload, KEY, &account()).unwrap(),
            OrderSnapshotEvent::RequestCompleted
        ));
    }
    for payload in payloads(351) {
        assert!(matches!(
            ledger::decode_order_snapshot_event(&payload, KEY, &account()).unwrap(),
            OrderSnapshotEvent::InterleavedNotification
        ));
    }
}

#[test]
fn recorded_startup_and_position_responses_decode() {
    for payload in payloads(301) {
        let info = ledger::decode_login_info(&payload, KEY).unwrap();
        assert_eq!(
            (info.tp_max_session_count, info.op_max_session_count),
            (Some(1), Some(10))
        );
    }
    let accounts: Vec<_> = payloads(303)
        .iter()
        .map(|payload| ledger::decode_account_list_event(payload, KEY).unwrap())
        .collect();
    assert!(
        matches!(&accounts[..], [AccountListEvent::Account(found), AccountListEvent::Completed]
        if found.identity == account())
    );
    let routes: Vec<_> = payloads(311)
        .iter()
        .map(|payload| order::decode_trade_route_event(payload, KEY).unwrap())
        .collect();
    assert!(
        matches!(&routes[..], [TradeRouteEvent::Route(route), TradeRouteEvent::Completed]
        if route.exchange == "CME" && route.is_default)
    );
    for payload in payloads(309) {
        order::decode_subscribe_order_updates_response(&payload, KEY).unwrap();
    }

    let mut accounts_seen = 0;
    for row in recorded().into_iter().filter(|row| row.plant == "PNL") {
        let is_snapshot = match row.template_id {
            450 => {
                codec::decode::<protocol::InstrumentPnLPositionUpdate>(&row.payload)
                    .unwrap()
                    .is_snapshot
            }
            451 => {
                codec::decode::<protocol::AccountPnLPositionUpdate>(&row.payload)
                    .unwrap()
                    .is_snapshot
            }
            _ => Some(true),
        };
        if is_snapshot != Some(true) {
            continue;
        }
        match ledger::decode_pnl_snapshot_event(&row.payload, KEY, &account()).unwrap() {
            PnlSnapshotEvent::Account(summary) => {
                assert_eq!(summary.available_buying_power, None);
                assert_eq!(summary.net_quantity, Some(0));
                accounts_seen += 1;
            }
            PnlSnapshotEvent::Instrument(position) => assert_eq!(position.net_quantity, 0),
            PnlSnapshotEvent::RequestCompleted => {}
        }
    }
    assert!(accounts_seen > 0);
}

#[test]
fn recorded_market_data_and_front_month_responses_decode() {
    for payload in payloads(101) {
        market::accept_market_data_response(&payload).unwrap();
    }
    let trades: Vec<_> = payloads(150)
        .iter()
        .filter_map(
            |payload| match market::decode_market_data_event(payload).unwrap() {
                MarketDataEvent::LastTrade(trade) => Some((trade.price, trade.is_snapshot)),
                MarketDataEvent::LastTradeUnchanged => None,
                other => panic!("unexpected market event {other:?}"),
            },
        )
        .collect();
    assert_eq!(
        trades,
        [
            (dec!(28066.25), true),
            (dec!(28067.5), false),
            (dec!(28067.25), false),
            (dec!(28068.25), false),
            (dec!(28067.25), false),
            (dec!(28067), false),
        ]
    );
    for (payload, (root, exchange, symbol)) in payloads(114).iter().zip([
        ("MNQ", "CME", "MNQH7"),
        ("MES", "CME", "MESH7"),
        ("MGC", "COMEX", "MGCG7"),
    ]) {
        assert_eq!(
            front_month::decode_response(payload, KEY, root, exchange).unwrap(),
            symbol
        );
    }
}

fn recorded_child_with_price(price: f64) -> protocol::ExchangeOrderNotification {
    let mut child = live_notifications().remove(0);
    child.price = Some(price);
    child.basket_id = Some("basket-tp".to_string());
    child.exchange_order_id = Some("basket-tp".to_string());
    child.original_basket_id = Some("basket-3".to_string());
    child.bracket_type =
        Some(protocol::exchange_order_notification::BracketType::TargetAndStopStatic as i32);
    child
}

fn entry_fill_after_child(price: f64) -> Vec<Vec<u8>> {
    let fill = live_notifications().pop().unwrap();
    [recorded_child_with_price(price), fill]
        .iter()
        .map(|event| codec::encode(event).unwrap())
        .collect()
}

#[test]
fn recorded_child_with_the_lowest_positive_price_keeps_the_stream_alive() {
    let events = replay(&entry_fill_after_child(0.25)).unwrap();
    assert_eq!(events.last().unwrap().last_fill_price, Some(dec!(28096)));
}

#[test]
fn negative_child_price_does_not_stop_the_order_stream() {
    let events = replay(&entry_fill_after_child(-0.5)).unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].price, Some(dec!(0)));
    assert_eq!(events.last().unwrap().last_fill_price, Some(dec!(28096)));
}

#[test]
fn negative_child_price_does_not_fail_the_order_snapshot() {
    let mut child = recorded_child_with_price(-0.5);
    child.is_snapshot = Some(true);
    child.status = Some("open".to_string());
    child.quantity = Some(1);
    let payload = codec::encode(&child).unwrap();
    match ledger::decode_order_snapshot_event(&payload, KEY, &account()).unwrap() {
        OrderSnapshotEvent::Snapshot(order) => assert_eq!(order.price, Some(dec!(0))),
        other => panic!("unexpected snapshot event {other:?}"),
    }
}

fn history_child(price: f64) -> protocol::RithmicOrderNotification {
    protocol::RithmicOrderNotification {
        template_id: 351,
        notify_type: Some(protocol::rithmic_order_notification::NotifyType::Open as i32),
        is_snapshot: Some(true),
        fcm_id: Some("FCM".to_string()),
        ib_id: Some("IB".to_string()),
        account_id: Some("ACCOUNT".to_string()),
        basket_id: Some("basket-tp".to_string()),
        original_basket_id: Some("basket-3".to_string()),
        exchange: Some("CME".to_string()),
        symbol: Some("MNQH7".to_string()),
        status: Some("open".to_string()),
        transaction_type: Some(protocol::rithmic_order_notification::TransactionType::Buy as i32),
        price_type: Some(protocol::rithmic_order_notification::PriceType::Limit as i32),
        quantity: Some(1),
        price: Some(price),
        ..Default::default()
    }
}

#[test]
fn negative_short_take_profit_is_zero_in_order_history_and_351_snapshots() {
    let payload = codec::encode(&history_child(-0.5)).unwrap();
    match ledger::decode_order_history_event(&payload, KEY, &account(), "basket-tp").unwrap() {
        ledger::OrderHistoryEvent::Notification(order) => {
            assert_eq!(order.price, Some(dec!(0)))
        }
        other => panic!("unexpected history event {other:?}"),
    }
    match ledger::decode_order_snapshot_event(&payload, KEY, &account()).unwrap() {
        OrderSnapshotEvent::Snapshot(order) => assert_eq!(order.price, Some(dec!(0))),
        other => panic!("unexpected snapshot event {other:?}"),
    }
}

#[test]
fn other_negative_prices_are_still_rejected() {
    use protocol::exchange_order_notification::{PriceType, TransactionType};
    type Change = fn(&mut protocol::ExchangeOrderNotification);
    let cases: [(&str, Change); 6] = [
        ("long take-profit", |child| {
            child.transaction_type = Some(TransactionType::Sell as i32)
        }),
        ("stop-market price", |child| {
            child.price_type = Some(PriceType::StopMarket as i32)
        }),
        ("stop-limit price", |child| {
            child.price_type = Some(PriceType::StopLimit as i32)
        }),
        ("trigger price", |child| child.trigger_price = Some(-0.5)),
        ("average fill price", |child| {
            child.avg_fill_price = Some(-0.5)
        }),
        ("infinite price", |child| {
            child.price = Some(f64::NEG_INFINITY)
        }),
    ];
    for (name, change) in cases {
        let mut child = recorded_child_with_price(-0.5);
        change(&mut child);
        assert!(replay(&[codec::encode(&child).unwrap()]).is_err(), "{name}");
        child.is_snapshot = Some(true);
        let payload = codec::encode(&child).unwrap();
        assert!(
            ledger::decode_order_snapshot_event(&payload, KEY, &account()).is_err(),
            "{name}"
        );
    }
    let mut fill = recorded_child_with_price(-0.5);
    fill.fill_price = Some(-0.5);
    assert!(replay(&[codec::encode(&fill).unwrap()]).is_err());

    let mut long = history_child(-0.5);
    long.transaction_type =
        Some(protocol::rithmic_order_notification::TransactionType::Sell as i32);
    let mut stop = history_child(-0.5);
    stop.price_type = Some(protocol::rithmic_order_notification::PriceType::StopMarket as i32);
    for row in [long, stop] {
        let payload = codec::encode(&row).unwrap();
        assert!(
            ledger::decode_order_history_event(&payload, KEY, &account(), "basket-tp").is_err()
        );
    }
}
