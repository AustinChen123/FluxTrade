use anyhow::{Context, Result};
use tracing::warn;

use super::lake::Lake;
use super::transport::PayloadOutcome;
use super::{codec, front_month, protocol, session};

const SUBSCRIBED_BITS: [protocol::request_market_data_update::UpdateBits; 2] = [
    protocol::request_market_data_update::UpdateBits::LastTrade,
    protocol::request_market_data_update::UpdateBits::Bbo,
];

#[derive(clap::Args)]
pub(crate) struct Contracts {
    #[arg(long)]
    pub nq: String,
    #[arg(long)]
    pub mnq: String,
    #[arg(long)]
    pub es: String,
    #[arg(long)]
    pub mes: String,
    #[arg(long)]
    pub gc: String,
    #[arg(long)]
    pub mgc: String,
}

impl Contracts {
    fn dated(&self) -> [(&'static str, &'static str, &str); 6] {
        [
            ("NQ", "CME", &self.nq),
            ("MNQ", "CME", &self.mnq),
            ("ES", "CME", &self.es),
            ("MES", "CME", &self.mes),
            ("GC", "COMEX", &self.gc),
            ("MGC", "COMEX", &self.mgc),
        ]
    }
}

fn startup_payloads(contracts: &Contracts) -> Result<Vec<Vec<u8>>> {
    let mut payloads = Vec::new();
    for (root, exchange, _) in contracts.dated() {
        payloads.push(front_month::request_with_updates(
            root, root, exchange, true,
        )?);
    }
    for (_, exchange, symbol) in contracts.dated() {
        for bit in SUBSCRIBED_BITS {
            payloads.push(codec::encode(&protocol::RequestMarketDataUpdate {
                template_id: 100,
                user_msg: vec![format!("{symbol}:{}", bit as i32)],
                symbol: Some(symbol.to_string()),
                exchange: Some(exchange.to_string()),
                request: Some(protocol::request_market_data_update::Request::Subscribe as i32),
                update_bits: Some(bit as u32),
            })?);
        }
    }
    Ok(payloads)
}

fn concern(payload: &[u8], contracts: &Contracts) -> Result<Option<String>> {
    let template = codec::template_id(payload)?;
    let root = match template {
        150 | 151 => return Ok(None),
        101 => {
            let response: protocol::ResponseMarketDataUpdate = codec::decode(payload)?;
            session::ensure_success(&response.rp_code).with_context(|| {
                format!(
                    "Rithmic subscription {} denied: {:?}",
                    response.user_msg.join(","),
                    response.rp_code
                )
            })?;
            return Ok(None);
        }
        75 => {
            let reject: protocol::Reject = codec::decode(payload)?;
            return Ok(Some(format!(
                "Rithmic rejected a request: {} {:?}",
                reject.user_msg.join(","),
                reject.rp_code
            )));
        }
        114 => codec::decode::<protocol::ResponseFrontMonthContract>(payload)?
            .user_msg
            .into_iter()
            .next(),
        159 => codec::decode::<protocol::FrontMonthContractUpdate>(payload)?.symbol,
        other => return Ok(Some(format!("unknown Rithmic template {other}"))),
    };
    let Some((root, exchange, configured)) = contracts
        .dated()
        .into_iter()
        .find(|(product, _, _)| Some(*product) == root.as_deref())
    else {
        return Ok(Some(format!(
            "Rithmic front-month answer for an unrequested product {root:?}"
        )));
    };
    let event = front_month::decode_live_event(payload, root, root, exchange, configured)
        .with_context(|| format!("Rithmic front month of {root} is not confirmed"))?;
    Ok(match event {
        Some(front_month::FrontMonthEvent::RolloverRequired(front)) => Some(format!(
            "Rithmic front month of {root} is {front}, not the configured {configured}"
        )),
        _ => None,
    })
}

fn handle_frame(lake: &Lake, contracts: &Contracts, payload: Vec<u8>) -> Result<PayloadOutcome> {
    match concern(&payload, contracts) {
        Ok(None) => {}
        Ok(Some(text)) => warn!("{text}"),
        Err(error) => warn!("{error:#}"),
    }
    let outcome = if matches!(codec::template_id(&payload), Ok(150 | 151)) {
        PayloadOutcome::RuntimeVerified
    } else {
        PayloadOutcome::Handled
    };
    lake.frame(payload).context("Rithmic frame not recorded")?;
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::super::lake::tests::read_run;
    use super::*;

    fn contracts() -> Contracts {
        Contracts {
            nq: "NQH7".into(),
            mnq: "MNQH7".into(),
            es: "ESH7".into(),
            mes: "MESH7".into(),
            gc: "GCG7".into(),
            mgc: "MGCG7".into(),
        }
    }

    fn front_month(request_key: &str, root: &str, symbol: &str) -> Vec<u8> {
        codec::encode(&protocol::ResponseFrontMonthContract {
            template_id: 114,
            user_msg: vec![request_key.into()],
            rp_code: vec!["0".into()],
            symbol: Some(root.into()),
            exchange: Some("CME".into()),
            is_front_month_symbol: Some(true),
            trading_symbol: Some(symbol.into()),
            trading_exchange: Some("CME".into()),
            ..Default::default()
        })
        .unwrap()
    }

    fn front_month_update(root: &str, symbol: &str) -> Vec<u8> {
        codec::encode(&protocol::FrontMonthContractUpdate {
            template_id: 159,
            symbol: Some(root.into()),
            exchange: Some("CME".into()),
            is_front_month_symbol: Some(true),
            trading_symbol: Some(symbol.into()),
            trading_exchange: Some("CME".into()),
            ..Default::default()
        })
        .unwrap()
    }

    fn subscription_response(user_msg: &str, code: &str) -> Vec<u8> {
        codec::encode(&protocol::ResponseMarketDataUpdate {
            template_id: 101,
            user_msg: vec![user_msg.into()],
            rp_code: vec![code.into()],
        })
        .unwrap()
    }

    fn bare(template_id: i32) -> Vec<u8> {
        codec::encode(&protocol::ResponseHeartbeat {
            template_id,
            ..Default::default()
        })
        .unwrap()
    }

    #[test]
    fn startup_subscribes_six_contracts_with_both_bits() {
        let payloads = startup_payloads(&contracts()).unwrap();
        assert_eq!(payloads.len(), 18);
        let front: Vec<_> = payloads[..6]
            .iter()
            .map(|payload| {
                let request: protocol::RequestFrontMonthContract = codec::decode(payload).unwrap();
                assert_eq!(request.template_id, 113);
                assert_eq!(request.need_updates, Some(true));
                (
                    request.user_msg.join(","),
                    request.symbol.unwrap(),
                    request.exchange.unwrap(),
                )
            })
            .collect();
        let expected = [
            ("NQ", "CME"),
            ("MNQ", "CME"),
            ("ES", "CME"),
            ("MES", "CME"),
            ("GC", "COMEX"),
            ("MGC", "COMEX"),
        ]
        .map(|(root, exchange)| (root.to_string(), root.to_string(), exchange.to_string()));
        assert_eq!(front, expected);
        let subscriptions: Vec<_> = payloads[6..]
            .iter()
            .map(|payload| {
                let request: protocol::RequestMarketDataUpdate = codec::decode(payload).unwrap();
                assert_eq!((request.template_id, request.request), (100, Some(1)));
                format!(
                    "{} {} {} {}",
                    request.user_msg.join(","),
                    request.symbol.unwrap(),
                    request.exchange.unwrap(),
                    request.update_bits.unwrap()
                )
            })
            .collect();
        assert_eq!(
            subscriptions,
            [
                "NQH7:1 NQH7 CME 1",
                "NQH7:2 NQH7 CME 2",
                "MNQH7:1 MNQH7 CME 1",
                "MNQH7:2 MNQH7 CME 2",
                "ESH7:1 ESH7 CME 1",
                "ESH7:2 ESH7 CME 2",
                "MESH7:1 MESH7 CME 1",
                "MESH7:2 MESH7 CME 2",
                "GCG7:1 GCG7 COMEX 1",
                "GCG7:2 GCG7 COMEX 2",
                "MGCG7:1 MGCG7 COMEX 1",
                "MGCG7:2 MGCG7 COMEX 2",
            ]
        );
    }

    #[test]
    fn denials_unknown_templates_and_other_front_months_are_named() {
        let text = |payload: Vec<u8>| match concern(&payload, &contracts()) {
            Ok(text) => text,
            Err(error) => Some(format!("{error:#}")),
        };
        for quiet in [
            bare(150),
            bare(151),
            subscription_response("MNQH7:1", "0"),
            front_month("MNQ", "MNQ", "MNQH7"),
            front_month_update("MNQ", "MNQH7"),
            front_month("NQ", "NQ", "NQH7"),
        ] {
            assert_eq!(text(quiet), None);
        }
        for (payload, expected) in [
            (subscription_response("GCG7:2", "13"), "GCG7:2 denied"),
            (subscription_response("MESH7:1", "7"), "MESH7:1 denied"),
            (bare(75), "rejected a request"),
            (bare(999), "unknown Rithmic template 999"),
            (
                front_month("MNQ", "MNQ", "MNQM7"),
                "MNQ is MNQM7, not the configured MNQH7",
            ),
            (
                front_month_update("ES", "ESM7"),
                "ES is ESM7, not the configured ESH7",
            ),
            (front_month("MNQ", "MNQ", "bad"), "MNQ is not confirmed"),
            (front_month("CL", "CL", "CLG7"), "unrequested product"),
        ] {
            let found = text(payload).unwrap_or_default();
            assert!(found.contains(expected), "{expected}: {found}");
        }
    }

    #[test]
    fn every_frame_is_recorded_and_none_is_fatal() {
        let root = tempdir().unwrap();
        let lake = Lake::open(root.path().to_path_buf());
        let run_id = lake.run_id().to_owned();
        let frames = [
            (subscription_response("GCG7:2", "13"), false),
            (bare(75), false),
            (bare(999), false),
            (front_month("MNQ", "MNQ", "bad"), false),
            (vec![0xff], false),
            (bare(150), true),
            (bare(151), true),
        ];
        for (payload, verified) in &frames {
            let outcome = handle_frame(&lake, &contracts(), payload.clone()).unwrap();
            assert_eq!(outcome == PayloadOutcome::RuntimeVerified, *verified);
        }
        lake.close().unwrap();

        let recorded: Vec<_> = read_run(root.path(), &run_id)
            .into_iter()
            .map(|record| record.body)
            .collect();
        assert_eq!(recorded, frames.map(|(payload, _)| payload));
    }
}
