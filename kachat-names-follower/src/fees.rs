//! What .kachat transactions paid miners, for history rows indexed before the follower recorded
//! it (`names_history.fee`, new rows get it from the node's spent amounts as they are indexed).
//!
//! A background task asks the Kaspa REST API for each such transaction with its previous
//! outpoints resolved, and stores inputs minus outputs: the network fee plus the registry's
//! price, which is paid as fee. A transaction the API cannot account for gets -1, so it is not
//! asked about again and is left out of the totals. Only where the REST API is allowed
//! (KACHAT_NAMES_REST_BOOTSTRAP is not `off`).
use std::collections::HashMap;
use std::time::Duration;

use anyhow::Result;
use serde_json::Value;
use sqlx::PgPool;
use tracing::{info, warn};

const BATCH: i64 = 20;
/// Failed answers a transaction gets, while the API answers the others, before it is given -1.
const MAX_FAILURES: u32 = 10;

/// Runs for the life of the follower: a batch every couple of seconds while rows are missing a
/// fee, then a look every ten minutes.
pub async fn backfill(pool: PgPool, http: reqwest::Client, base: String) {
    let mut total = 0usize;
    let mut failing: HashMap<Vec<u8>, u32> = HashMap::new();
    loop {
        let pause = match step(&pool, &http, &base, &mut failing).await {
            Ok(0) => {
                if total > 0 {
                    info!("[names] fees: filled in {total} older transaction(s) from {base}");
                    total = 0;
                }
                600
            }
            Ok(n) => {
                total += n;
                2
            }
            Err(e) => {
                warn!("[names] fees: {e}; trying again in 5 minutes");
                300
            }
        };
        tokio::time::sleep(Duration::from_secs(pause)).await;
    }
}

/// One batch; how many transactions got an answer (0 = nothing left, or the API is not answering).
/// Transactions the API failed on come last, so a batch of them can't hold up every other fee;
/// one it keeps failing on while it answers the others is given -1 after MAX_FAILURES.
async fn step(pool: &PgPool, http: &reqwest::Client, base: &str, failing: &mut HashMap<Vec<u8>, u32>) -> Result<usize> {
    let failed_before: Vec<Vec<u8>> = failing.keys().cloned().collect();
    let ids: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT tx_id FROM names_history WHERE fee IS NULL GROUP BY tx_id ORDER BY tx_id = ANY($2), tx_id LIMIT $1",
    )
    .bind(BATCH)
    .bind(&failed_before)
    .fetch_all(pool)
    .await?;
    let mut answered = 0;
    let mut failed = Vec::new();
    for id in ids {
        let url = format!(
            "{base}/transactions/{}?inputs=true&outputs=true&resolve_previous_outpoints=light",
            hex::encode(&id)
        );
        let fee = match http.get(&url).send().await {
            Ok(r) if r.status().is_success() => match r.json::<Value>().await {
                Ok(tx) => fee_of(&tx).unwrap_or(-1),
                Err(_) => {
                    failed.push(id);
                    continue;
                }
            },
            Ok(r) if r.status() == reqwest::StatusCode::NOT_FOUND => -1,
            // The API is busy or down: this one is asked again later.
            _ => {
                failed.push(id);
                continue;
            }
        };
        set_fee(pool, &id, fee).await?;
        failing.remove(&id);
        answered += 1;
    }
    // Each failure puts the transaction last next time; it counts toward MAX_FAILURES only while
    // the API answers others, so nothing is given up while it is down.
    for id in &failed {
        failing.entry(id.clone()).or_default();
    }
    if answered > 0 {
        for id in failed {
            let failures = failing.entry(id.clone()).or_default();
            *failures += 1;
            if *failures >= MAX_FAILURES {
                warn!("[names] fees: no answer for {} after {MAX_FAILURES} tries; left out", hex::encode(&id));
                set_fee(pool, &id, -1).await?;
                failing.remove(&id);
            }
        }
    }
    Ok(answered)
}

async fn set_fee(pool: &PgPool, id: &[u8], fee: i64) -> Result<()> {
    sqlx::query("UPDATE names_history SET fee = $1 WHERE tx_id = $2 AND fee IS NULL")
        .bind(fee)
        .bind(id)
        .execute(pool)
        .await?;
    Ok(())
}

fn amount(v: &Value) -> Option<u64> {
    v.as_u64().or_else(|| v.as_str()?.parse().ok())
}

/// Inputs minus outputs, in sompi; None unless every input's amount is there.
pub fn fee_of(tx: &Value) -> Option<i64> {
    let mut spent: u64 = 0;
    for i in tx["inputs"].as_array()? {
        spent = spent.checked_add(amount(&i["previous_outpoint_amount"])?)?;
    }
    let mut out: u64 = 0;
    for o in tx["outputs"].as_array()? {
        out = out.checked_add(amount(&o["amount"])?)?;
    }
    i64::try_from(spent.checked_sub(out)?).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_registration_pays_its_price_and_the_network_fee() {
        // testnet-10 tx 0847d5c9…: a .kachat registration (amounts as the REST API serves them).
        let tx = serde_json::json!({
            "inputs": [{"previous_outpoint_amount": 100000000}, {"previous_outpoint_amount": "996685271298"},
                       {"previous_outpoint_amount": 100000000}],
            "outputs": [{"amount": 100000000}, {"amount": 100000000}, {"amount": 100000000}, {"amount": "991583689898"}],
        });
        assert_eq!(fee_of(&tx), Some(5_001_581_400));
    }

    #[test]
    fn unknown_input_amounts_give_no_fee() {
        let tx = serde_json::json!({"inputs": [{"previous_outpoint_amount": null}], "outputs": [{"amount": 1}]});
        assert_eq!(fee_of(&tx), None);
        assert_eq!(fee_of(&serde_json::json!({"inputs": [{"previous_outpoint_amount": 1}], "outputs": [{"amount": 2}]})), None);
    }
}
