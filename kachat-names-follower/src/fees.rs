//! What .kachat transactions paid miners, for history rows indexed before the follower recorded
//! it (`names_history.fee`, new rows get it from the node's spent amounts as they are indexed).
//!
//! A background task asks the Kaspa REST API for each such transaction with its previous
//! outpoints resolved, and stores inputs minus outputs: the network fee plus the registry's
//! price, which is paid as fee. A transaction the API cannot account for (an answer without
//! every input amount, or MAX_FAILURES failed answers, a 404 included) gets -1, so it is not
//! asked about again and is left out of the totals. Failures count only while the API is up: a
//! refusal (401, 403 …), rate limiting, a server error or a body that is not JSON is trouble in
//! front of it, not an answer about the transaction. Only where the REST API is allowed
//! (KACHAT_NAMES_REST_BOOTSTRAP is not `off`).
use std::collections::HashMap;
use std::time::Duration;

use anyhow::Result;
use serde_json::Value;
use sqlx::PgPool;
use tracing::{info, warn};

const BATCH: i64 = 20;
/// Failed answers a transaction gets, while the API is up, before it is given -1.
const MAX_FAILURES: u32 = 10;

/// Asked when no transaction in a batch got an answer, to tell "the API is down" (nothing
/// counts) from "the API is up and fails only on these" (each failure counts). Any answer that is
/// not a sign of trouble (`api_trouble`) says it is up, a 404 included; a success must be JSON
/// (a firewall's challenge page is not the API).
const PROBE_PATH: &str = "/info/blockdag";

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
/// one it keeps failing on while the API is up is given -1 after MAX_FAILURES, however few are
/// pending.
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
    // Some answer about a failed transaction showed the API itself is up (a 404, a bad body).
    let mut api_up = false;
    for id in ids {
        let url = format!(
            "{base}/transactions/{}?inputs=true&outputs=true&resolve_previous_outpoints=light",
            hex::encode(&id)
        );
        let fee = match http.get(&url).send().await {
            Ok(r) if r.status().is_success() => match r.json::<Value>().await {
                Ok(tx) => fee_of(&tx).unwrap_or(-1),
                // Not JSON: a firewall's or proxy's page in front of the API, not its answer, so
                // no sign that the API is up.
                Err(_) => {
                    failed.push(id);
                    continue;
                }
            },
            // A 404 (the API may not have indexed it yet) or another failed answer: asked again
            // later, and given -1 only after MAX_FAILURES like any other failure.
            Ok(r) => {
                api_up |= !api_trouble(r.status());
                failed.push(id);
                continue;
            }
            // No answer: the API may be down.
            Err(_) => {
                failed.push(id);
                continue;
            }
        };
        set_fee(pool, &id, fee).await?;
        failing.remove(&id);
        answered += 1;
    }
    // Each failure puts the transaction last next time; it counts toward MAX_FAILURES only while
    // the API is up, so nothing is given up while it is down. With nothing else answered in this
    // batch (a few failing transactions and nothing else pending), the API is asked directly.
    for id in &failed {
        failing.entry(id.clone()).or_default();
    }
    if !failed.is_empty() && answered == 0 && !api_up {
        api_up = probe(http, base).await;
    }
    if counts_failures(answered, api_up) {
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

/// Whether failures count toward MAX_FAILURES: only while the API is up.
fn counts_failures(answered: usize, api_up: bool) -> bool {
    answered > 0 || api_up
}

/// An HTTP status that says the API (or what is in front of it) is in trouble or refused to
/// answer, not that it failed on this one transaction: an answer refused (401, 403, 407, 451: a
/// firewall or an auth wall answers everything this way), a timeout (408), rate limiting, server
/// errors, and a redirect left unfollowed. Only "no such transaction" (404) and the like say the
/// API is up.
fn api_trouble(status: reqwest::StatusCode) -> bool {
    use reqwest::StatusCode as S;
    matches!(
        status,
        S::UNAUTHORIZED
            | S::FORBIDDEN
            | S::PROXY_AUTHENTICATION_REQUIRED
            | S::REQUEST_TIMEOUT
            | S::TOO_MANY_REQUESTS
            | S::UNAVAILABLE_FOR_LEGAL_REASONS
    ) || status.is_server_error()
        || status.is_redirection()
}

/// Whether the API is up: it answers a cheap request without trouble, a success in JSON.
async fn probe(http: &reqwest::Client, base: &str) -> bool {
    match http.get(format!("{base}{PROBE_PATH}")).send().await {
        Ok(r) if api_trouble(r.status()) => false,
        Ok(r) if r.status().is_success() => r.json::<Value>().await.is_ok(),
        Ok(_) => true,
        Err(_) => false,
    }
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
    fn failures_count_only_while_the_api_is_up() {
        use reqwest::StatusCode;
        // A 404 or a client error is an answer: the API is up, so the failure counts.
        for status in [StatusCode::NOT_FOUND, StatusCode::BAD_REQUEST, StatusCode::GONE, StatusCode::OK] {
            assert!(!api_trouble(status), "{status}");
        }
        // Refused (a firewall answering everything 401/403), timed out, limited, broken: trouble,
        // so pending transactions are not given -1 for it.
        for status in [StatusCode::UNAUTHORIZED, StatusCode::FORBIDDEN, StatusCode::PROXY_AUTHENTICATION_REQUIRED,
            StatusCode::REQUEST_TIMEOUT, StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS, StatusCode::FOUND,
            StatusCode::TOO_MANY_REQUESTS, StatusCode::INTERNAL_SERVER_ERROR, StatusCode::BAD_GATEWAY,
            StatusCode::SERVICE_UNAVAILABLE, StatusCode::GATEWAY_TIMEOUT]
        {
            assert!(api_trouble(status), "{status}");
        }
        // Others answered, or the API showed it is up (however few are pending): failures count.
        assert!(counts_failures(3, false));
        assert!(counts_failures(0, true));
        // Nothing answered and no sign of life: the API may be down, nothing counts.
        assert!(!counts_failures(0, false));
    }

    #[test]
    fn unknown_input_amounts_give_no_fee() {
        let tx = serde_json::json!({"inputs": [{"previous_outpoint_amount": null}], "outputs": [{"amount": 1}]});
        assert_eq!(fee_of(&tx), None);
        assert_eq!(fee_of(&serde_json::json!({"inputs": [{"previous_outpoint_amount": 1}], "outputs": [{"amount": 2}]})), None);
    }
}
