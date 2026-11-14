// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
// -------------------------------------------------------------------------------------------------

//! Data API v2 cursor and account-position contracts against a local HTTP peer.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use axum::{Json, Router, extract::Query, routing::get};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::identifiers::InstrumentId;
use nautilus_polymarket::http::data_api::PolymarketDataApiHttpClient;
use serde_json::json;

async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (format!("http://{address}/v2"), task)
}

#[tokio::test]
async fn v2_positions_walks_short_pages_and_preserves_the_wallet_and_dust_filter() {
    let observed = Arc::new(Mutex::new(Vec::new()));
    let observations = Arc::clone(&observed);
    let router = Router::new().route("/v2/positions", get(move |Query(params): Query<HashMap<String, String>>| {
        let observed = Arc::clone(&observations);
        async move {
            let second = params.contains_key("cursor");
            observed.lock().unwrap().push(params);
            Json(json!({"data":[{"token_id": if second {"222"} else {"111"},
                "condition_id":"0xcondition", "current_size":"0.000001", "avg_price":"0.5"}],
                "pagination":{"has_more":!second, "next_cursor": if second {None} else {Some("opaque-cursor")}}}))
        }
    }));
    let (url, server) = serve(router).await;
    let client = PolymarketDataApiHttpClient::new(Some(url), 5).unwrap();
    let positions = client.get_positions("0xwallet").await.unwrap();
    server.abort();
    assert_eq!(positions.len(), 2);
    assert_eq!(positions[0].asset, "111");
    assert_eq!(positions[1].size.to_string(), "0.000001");
    let requests = observed.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for request in requests.iter() {
        assert_eq!(request.get("user").unwrap(), "0xwallet");
        assert_eq!(request.get("filter_amount").unwrap(), "0.000000001");
        assert!(!request.contains_key("offset"));
    }
    assert_eq!(requests[1].get("cursor").unwrap(), "opaque-cursor");
}

#[tokio::test]
async fn v2_trade_walk_does_not_end_on_an_empty_page_with_a_next_cursor() {
    let observed = Arc::new(Mutex::new(Vec::new()));
    let observations = Arc::clone(&observed);
    let now = get_atomic_clock_realtime().get_time_ns().as_u64();
    let timestamp = (now / 1_000_000_000) as i64 - 1;
    let router = Router::new().route("/v2/trades", get(move |Query(params): Query<HashMap<String, String>>| {
        let observed = Arc::clone(&observations);
        async move {
            let page = params.get("cursor").cloned().unwrap_or_default();
            observed.lock().unwrap().push(params);
            let (data, next) = if page == "empty" { (vec![], Some("last")) }
                else { (vec![json!({"token_id":"111", "condition_id":"0xcondition", "side":"BUY", "price":0.5,
                    "size":10.123456, "timestamp":timestamp, "transaction_hash": if page == "last" {"0xtwo"} else {"0xone"}})],
                    if page == "last" {None} else {Some("empty")}) };
            Json(json!({"data":data,"pagination":{"has_more":next.is_some(),"next_cursor":next}}))
        }
    }));
    let (url, server) = serve(router).await;
    let client = PolymarketDataApiHttpClient::new(Some(url), 5).unwrap();
    let trades = client
        .request_trade_ticks(
            InstrumentId::from("0xcondition-111.POLYMARKET"),
            "0xcondition",
            "111",
            6,
            6,
            Some(UnixNanos::from(now - 60_000_000_000)),
            Some(UnixNanos::from(now)),
            None,
        )
        .await
        .unwrap();
    server.abort();
    assert_eq!(trades.len(), 2);
    assert_eq!(trades[0].size.to_string(), "10.123456");
    let requests = observed.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(
        requests
            .iter()
            .all(|request| request.get("condition").map(String::as_str) == Some("0xcondition"))
    );
}

#[tokio::test]
async fn v2_incomplete_cursor_metadata_never_returns_a_partial_position_snapshot() {
    let router = Router::new().route(
        "/v2/positions",
        get(|| async {
            Json(json!({
        "data":[{"token_id":"111", "condition_id":"0xcondition", "current_size":"1"}],
        "pagination":{"has_more":true,"next_cursor":null}}))
        }),
    );
    let (url, server) = serve(router).await;
    let client = PolymarketDataApiHttpClient::new(Some(url), 5).unwrap();
    let result = client.get_positions("0xwallet").await;
    server.abort();
    assert!(result.is_err());
}

#[tokio::test]
async fn v2_raw_trade_window_is_filtered_locally_across_pages_which_ignore_dates() {
    let router = Router::new().route("/v2/trades", get(|Query(params): Query<HashMap<String, String>>| async move {
        let second = params.contains_key("cursor");
        let timestamps = if second { vec![200, 199, 198] } else { vec![300, 200] };
        Json(json!({"data": timestamps.into_iter().enumerate().map(|(index, timestamp)| json!({
            "token_id":"111", "condition_id":"0xcondition", "side":"BUY", "price":0.5, "size":1,
            "timestamp":timestamp, "transaction_hash":format!("{second}-{index}")
        })).collect::<Vec<_>>(), "pagination":{"has_more":!second,"next_cursor":if second {None} else {Some("second")}}}))
    }));
    let (url, server) = serve(router).await;
    let client = PolymarketDataApiHttpClient::new(Some(url), 5).unwrap();
    let rows = client
        .get_trades_in_window("0xcondition", Some(10), None, Some(199), Some(200))
        .await
        .unwrap();
    server.abort();
    assert_eq!(
        rows.iter().map(|row| row.timestamp).collect::<Vec<_>>(),
        vec![200, 200, 199]
    );
}
