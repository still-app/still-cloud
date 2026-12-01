//! Private loopback-only provider used by billing lifecycle regressions.
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::State,
    http::{Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::Notify};

use super::Paddle;

pub(super) const PRICE: &str = "pri_01gsz8z1q1n00f12qt82y31w15";
pub(super) const SUBSCRIPTION: &str = "sub_01h04vsc0qhwtsbsxh3422wjs4";
pub(super) const CUSTOMER: &str = "ctm_01grnn4zta5a1mf02jjze7y2ys";

#[derive(Default)]
pub(super) struct Data {
    pub transactions: Mutex<BTreeMap<String, Value>>,
    pub adjustments: Mutex<BTreeMap<String, Value>>,
    pub period_shift: AtomicI64,
    pub list_values: Mutex<Option<Vec<Value>>>,
    pub subscription_status: Mutex<String>,
    pub posts: AtomicUsize,
    pub calls: Mutex<Vec<String>>,
    pub reject_next: AtomicBool,
    pub lose_next: AtomicBool,
    pub hold_next: AtomicBool,
    pub started: Notify,
    pub release: Notify,
}

pub(super) struct Provider {
    pub paddle: Arc<Paddle>,
    pub data: Arc<Data>,
    task: tokio::task::JoinHandle<()>,
}

impl Provider {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let data = Arc::new(Data::default());
        *data.subscription_status.lock().unwrap() = "active".into();
        let router = Router::new().fallback(serve).with_state(data.clone());
        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let paddle = Arc::new(Paddle {
            api: Box::leak(format!("http://{address}").into_boxed_str()),
            api_key: "fixture-api-key".into(),
            webhook_secret: "fixture-webhook-secret".into(),
            client_token: "test_fixture".into(),
            prices: vec![PRICE.into()],
            sandbox: true,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(3))
                .build()
                .unwrap(),
        });
        Self { paddle, data, task }
    }
}
impl Drop for Provider {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(super) fn transaction(id: &str, intent: uuid::Uuid, status: &str) -> Value {
    let (start, end) = period(0);
    json!({"id":id,"status":status,"custom_data":{"still_checkout":intent},"collection_mode":"automatic",
        "customer_id":CUSTOMER,"currency_code":"USD","origin":"api","updated_at":chrono::Utc::now(),
        "billing_period":{"starts_at":start,"ends_at":end},"details":{"totals":{"grand_total":"1000"}},
        "items":[{"price":{"id":PRICE},"quantity":1}],"checkout":{"url":format!("https://checkout.example.invalid/pay?_ptxn={id}")},
        "subscription_id":if matches!(status,"paid"|"completed"){Some(SUBSCRIPTION)}else{None}})
}

pub(super) fn period(shift: i64) -> (chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>) {
    let start = chrono::Utc::now()
        .date_naive()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        + chrono::Duration::days(30 * shift);
    (start, start + chrono::Duration::days(30))
}

async fn serve(State(data): State<Arc<Data>>, method: Method, uri: Uri, body: Bytes) -> Response {
    data.calls.lock().unwrap().push(format!("{method} {uri}"));
    if uri.path() == "/transactions" && method == Method::POST {
        let count = data.posts.fetch_add(1, Ordering::SeqCst) + 1;
        let request: Value = serde_json::from_slice(&body).unwrap();
        if data.reject_next.swap(false, Ordering::SeqCst) {
            return StatusCode::BAD_REQUEST.into_response();
        }
        let id = format!("txn_{count:026}");
        let intent =
            uuid::Uuid::parse_str(request["custom_data"]["still_checkout"].as_str().unwrap())
                .unwrap();
        let value = transaction(&id, intent, "draft");
        data.transactions.lock().unwrap().insert(id, value.clone());
        data.started.notify_one();
        if data.hold_next.swap(false, Ordering::SeqCst) {
            data.release.notified().await;
        }
        if data.lose_next.swap(false, Ordering::SeqCst) {
            // The provider created the transaction, but the caller receives an
            // unusable success body and cannot know its transaction identity.
            return Response::new(Body::from("{"));
        }
        return Json(json!({"data":value})).into_response();
    }
    if uri.path() == "/transactions" && method == Method::GET {
        let url = reqwest::Url::parse(&format!("http://localhost{uri}")).unwrap();
        let after = url
            .query_pairs()
            .find(|(key, _)| key == "after")
            .map(|(_, value)| value.into_owned());
        let mut all = data.list_values.lock().unwrap().clone().unwrap_or_else(|| {
            data.transactions
                .lock()
                .unwrap()
                .values()
                .cloned()
                .collect()
        });
        if let Some((_, subscription)) = url.query_pairs().find(|(key, _)| key == "subscription_id")
        {
            all.retain(|v| v["subscription_id"] == subscription.as_ref());
        }
        if let Some((_, statuses)) = url.query_pairs().find(|(key, _)| key == "status") {
            all.retain(|v| {
                v["status"]
                    .as_str()
                    .is_some_and(|status| statuses.split(',').any(|s| s == status))
            });
        }
        all.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
        if let Some(after) = after {
            all.retain(|value| value["id"].as_str().is_some_and(|id| id > after.as_str()));
        }
        let more = all.len() > 30;
        all.truncate(30);
        return Json(json!({"data":all,"meta":{"pagination":{"has_more":more}}})).into_response();
    }
    if uri.path() == "/adjustments" {
        let url = reqwest::Url::parse(&format!("http://localhost{uri}")).unwrap();
        let filters: BTreeMap<_, _> = url
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        let values = data.adjustments.lock().unwrap();
        let mut all: Vec<_> = values
            .values()
            .filter(|v| {
                filters.get("id").is_none_or(|id| v["id"] == id.as_str())
                    && filters
                        .get("transaction_id")
                        .is_none_or(|id| v["transaction_id"] == id.as_str())
                    && filters
                        .get("after")
                        .is_none_or(|id| v["id"].as_str().is_some_and(|v| v > id.as_str()))
            })
            .cloned()
            .collect();
        all.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
        let more = all.len() > 50;
        all.truncate(50);
        return Json(json!({"data":all,"meta":{"pagination":{"has_more":more}}})).into_response();
    }
    if let Some(id) = uri.path().strip_prefix("/transactions/") {
        let mut transactions = data.transactions.lock().unwrap();
        let Some(value) = transactions.get_mut(id) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        if method == Method::PATCH {
            if value["status"] == "completed" {
                return StatusCode::BAD_REQUEST.into_response();
            }
            value["status"] = json!("canceled");
        }
        return Json(json!({"data":value})).into_response();
    }
    if uri.path() == format!("/subscriptions/{SUBSCRIPTION}") {
        let (start, end) = period(data.period_shift.load(Ordering::SeqCst));
        return Json(json!({"data":{"id":SUBSCRIPTION,"customer_id":CUSTOMER,"status":data.subscription_status.lock().unwrap().clone(),
            "updated_at":chrono::Utc::now(),"current_billing_period":{"starts_at":start,"ends_at":end},
            "items":[{"price":{"id":PRICE}}]}})).into_response();
    }
    StatusCode::NOT_FOUND.into_response()
}
