//! Axum HTTP layer: routing, middleware, and request/response handling.
//!
//! Entry point: [`serve`] starts the HTTP server.  [`router`] builds the
//! Axum [`Router`] for use in integration tests.

pub mod auth;
pub mod bucket_list;
pub mod config;
pub mod event_hub;
pub(crate) mod handlers;
pub mod iam;
pub(crate) mod jobs;
pub mod identity;
pub mod notify;
pub mod replication;
pub mod key_usage;
pub mod logging;
pub(crate) mod pipeline;
pub(crate) mod tls;
pub mod policy;
mod proxy_protocol;
pub mod range;
pub mod registry;
pub mod scan_store;
pub mod stats_store;
pub mod sysstat;
pub mod template;
pub mod ui;
pub mod xml;

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::Path as FsPath;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Path, RawQuery, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use axum::{Extension, Router};
use futures::{StreamExt, TryStreamExt};
use regex::Regex;

use self::auth::{auth_middleware, AuthState};
use self::identity::Identity;
use self::config::AppConfig;
use self::iam::IamStore;
use self::xml::{error_xml, list_buckets_xml, BucketListEntry, S3ErrorXml};
use crate::storage::errors::StorageError;
use crate::storage::metadata::is_valid_storage_class;
use crate::storage::metadata::quote_etag;
use crate::storage::store::{CompletePartRequest, LocalObjectStore};
use crate::storage::time::parse_http_date_ms;

const MAX_USER_META_BYTES: usize = 2 * 1024;

/// Marks a request that arrived as virtual-hosted-style
/// (`<bucket>.<public_hostname>`) and was rewritten to path-style. Holds the
/// path the client actually signed, which SigV4 verification must use instead
/// of the rewritten routing path.
#[derive(Debug, Clone)]
pub(crate) struct HostStyleRewrite {
    pub original_path: String,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct OperationActor {
    pub username: Option<String>,
    pub access_key: Option<String>,
}

impl OperationActor {
    fn label(&self) -> String {
        match (&self.username, &self.access_key) {
            (Some(username), Some(access_key)) => format!("{username}/{access_key}"),
            (Some(username), None) => username.clone(),
            (None, Some(access_key)) => format!("anonymous/{access_key}"),
            (None, None) => "anonymous".to_string(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum OperationMeasure {
    Bytes(u64),
    Objects(usize),
    Buckets(usize),
    Uploads(usize),
    Parts(usize),
}

#[derive(Debug, Clone, Copy)]
enum OperationDisposition {
    Partial,
}

#[derive(Debug, Clone)]
pub struct S3HttpConfig {
    pub address: SocketAddr,
    pub root: String,
    pub app_config: Arc<AppConfig>,
}

#[derive(Debug, Default)]
pub(crate) struct TrafficMetrics {
    bytes_in: AtomicU64,
    bytes_out: AtomicU64,
    active_gets: AtomicU64,
    active_puts: AtomicU64,
    get_requests: AtomicU64,
    put_requests: AtomicU64,
    head_requests: AtomicU64,
    delete_requests: AtomicU64,
    post_requests: AtomicU64,
    other_requests: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default)]
struct TrafficSnapshot {
    bytes_in: u64,
    bytes_out: u64,
    get_requests: u64,
    put_requests: u64,
    head_requests: u64,
    delete_requests: u64,
    post_requests: u64,
    other_requests: u64,
}

impl TrafficSnapshot {
    fn request_total(self) -> u64 {
        self.get_requests
            + self.put_requests
            + self.head_requests
            + self.delete_requests
            + self.post_requests
            + self.other_requests
    }

    fn saturating_sub(self, previous: Self) -> Self {
        Self {
            bytes_in: self.bytes_in.saturating_sub(previous.bytes_in),
            bytes_out: self.bytes_out.saturating_sub(previous.bytes_out),
            get_requests: self.get_requests.saturating_sub(previous.get_requests),
            put_requests: self.put_requests.saturating_sub(previous.put_requests),
            head_requests: self.head_requests.saturating_sub(previous.head_requests),
            delete_requests: self
                .delete_requests
                .saturating_sub(previous.delete_requests),
            post_requests: self.post_requests.saturating_sub(previous.post_requests),
            other_requests: self.other_requests.saturating_sub(previous.other_requests),
        }
    }
}

impl TrafficMetrics {
    fn add_request(&self, method: &Method) {
        let counter = match *method {
            Method::GET => &self.get_requests,
            Method::PUT => &self.put_requests,
            Method::HEAD => &self.head_requests,
            Method::DELETE => &self.delete_requests,
            Method::POST => &self.post_requests,
            _ => &self.other_requests,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    fn add_in(&self, bytes: u64) {
        self.bytes_in.fetch_add(bytes, Ordering::Relaxed);
    }

    fn add_out(&self, bytes: u64) {
        self.bytes_out.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Marks an in-flight download; decremented when the guard drops
    /// (i.e. when the response body stream finishes or is abandoned).
    pub(crate) fn begin_get(self: &Arc<Self>) -> ActiveTransferGuard {
        self.active_gets.fetch_add(1, Ordering::Relaxed);
        ActiveTransferGuard { metrics: self.clone(), is_get: true }
    }

    /// Marks an in-flight upload; decremented when the guard drops.
    pub(crate) fn begin_put(self: &Arc<Self>) -> ActiveTransferGuard {
        self.active_puts.fetch_add(1, Ordering::Relaxed);
        ActiveTransferGuard { metrics: self.clone(), is_get: false }
    }

    /// `(total_bytes_in, total_bytes_out)` since start — the task endpoint lets
    /// the client derive up/down rates from successive polls.
    pub(crate) fn byte_totals(&self) -> (u64, u64) {
        (
            self.bytes_in.load(Ordering::Relaxed),
            self.bytes_out.load(Ordering::Relaxed),
        )
    }

    /// Total requests seen across every method since start. Used by the runtime
    /// stats sampler to derive QPS from successive samples.
    pub(crate) fn request_total_count(&self) -> u64 {
        self.get_requests.load(Ordering::Relaxed)
            + self.put_requests.load(Ordering::Relaxed)
            + self.head_requests.load(Ordering::Relaxed)
            + self.delete_requests.load(Ordering::Relaxed)
            + self.post_requests.load(Ordering::Relaxed)
            + self.other_requests.load(Ordering::Relaxed)
    }

    fn snapshot(&self) -> TrafficSnapshot {
        TrafficSnapshot {
            bytes_in: self.bytes_in.load(Ordering::Relaxed),
            bytes_out: self.bytes_out.load(Ordering::Relaxed),
            get_requests: self.get_requests.load(Ordering::Relaxed),
            put_requests: self.put_requests.load(Ordering::Relaxed),
            head_requests: self.head_requests.load(Ordering::Relaxed),
            delete_requests: self.delete_requests.load(Ordering::Relaxed),
            post_requests: self.post_requests.load(Ordering::Relaxed),
            other_requests: self.other_requests.load(Ordering::Relaxed),
        }
    }
}

/// Builds the Axum router.  Exported so integration tests can call it directly.
pub fn router(store: LocalObjectStore, app_config: Arc<AppConfig>) -> Router {
    router_with_metrics(
        store,
        AuthState {
            config: app_config,
            iam: None,
            usage: None,
        },
        Arc::new(TrafficMetrics::default()),
        registry::TaskRegistry::new(),
    )
}

fn router_with_metrics(
    store: LocalObjectStore,
    auth_state: AuthState,
    metrics: Arc<TrafficMetrics>,
    tasks: Arc<registry::TaskRegistry>,
) -> Router {
    router_with_notify(store, auth_state, metrics, tasks, None)
}

/// [`router_with_metrics`] plus the replication pull API, which sits beside
/// the S3 router (its own token auth; no S3 middleware) when subscriptions
/// are enabled.
pub(crate) fn router_with_notify(
    store: LocalObjectStore,
    auth_state: AuthState,
    metrics: Arc<TrafficMetrics>,
    tasks: Arc<registry::TaskRegistry>,
    notify: Option<notify::NotifyService>,
) -> Router {
    let host_style_config = auth_state.config.clone();
    let cors_state = CorsMiddlewareState {
        config: auth_state.config.clone(),
        store: store.clone(),
    };
    let store_for_directory = store.clone();
    let inner = Router::new()
        .route("/minio/health/live", get(health_live))
        .route("/minio/health/ready", get(health_live))
        .route("/minio/v2/metrics/cluster", get(metrics_endpoint))
        .route("/minio/v2/metrics/node", get(metrics_endpoint))
        .route("/minio/v2/metrics/bucket", get(metrics_endpoint))
        .route("/minio/v2/metrics/resource", get(metrics_endpoint))
        .route("/minio/prometheus/metrics", get(metrics_endpoint))
        .route("/", get(list_buckets))
        .route("/{bucket}", any(bucket_route))
        .route("/{bucket}/", any(bucket_route))
        .route("/{bucket}/{*key}", any(object_route))
        // Innermost: register the in-flight task around the handler only (auth
        // must pass first). Request id is already set by the outer log layer.
        .layer(middleware::from_fn_with_state(
            tasks,
            task_registry_middleware,
        ))
        .layer(middleware::from_fn_with_state(auth_state, auth_middleware))
        // Before auth: a repeated query parameter could be read differently by
        // the policy check and the router.
        .layer(middleware::from_fn(reject_duplicate_query_params))
        .layer(middleware::from_fn_with_state(
            metrics,
            traffic_metrics_middleware,
        ))
        .layer(middleware::from_fn(log_middleware))
        // Presigned browser uploads originate on the separate management-UI
        // port. Handle their credential-free preflight and expose the S3 ETag
        // needed by multipart clients.
        .layer(middleware::from_fn_with_state(cors_state, s3_cors_middleware))
        .layer(DefaultBodyLimit::max(5 * 1024 * 1024 * 1024))
        .with_state(store);
    // `Router::layer` middleware runs only after a route has been matched, so
    // the host-style URI rewrite must wrap the finished router to influence
    // routing (and the auth layer's policy path) at all.
    // The pull API is matched *after* the host-style rewrite: on a
    // virtual-hosted request (`bucket.<public_hostname>/_rs3/changelog`) the
    // path is an object key, which the rewrite turns into
    // `/bucket/_rs3/changelog` so it reaches S3. Path-style `/_rs3/…` can
    // never be a bucket (bucket names start with a letter or digit).
    // The bucket directory (`/_rs3/buckets`, token-only) sits here for the
    // same reason, and only when a token is configured.
    let directory = bucket_list::router(store_for_directory, &host_style_config.auth.bucket_list_tokens);
    let mut routed = match notify {
        Some(service) => notify::pull::router(service),
        None => Router::new(),
    };
    if let Some(directory) = directory {
        routed = routed.merge(directory);
    }
    let routed = routed.fallback_service(inner);
    Router::new().fallback_service(tower::Layer::layer(
        &middleware::from_fn_with_state(host_style_config, host_style_middleware),
        routed,
    ))
}

#[derive(Clone)]
struct CorsMiddlewareState {
    config: Arc<AppConfig>,
    store: LocalObjectStore,
}

struct CorsDecision {
    expose_headers: String,
    max_age_seconds: u32,
}

fn cors_pattern_matches(pattern: &str, value: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    let Some((before, after)) = pattern.split_once('*') else {
        return pattern == value;
    };
    value.starts_with(before) && value.ends_with(after)
}

fn cors_rule_decision(
    config: &AppConfig,
    rules: &[crate::storage::metadata::CorsRule],
    origin: &str,
    method: &str,
    requested_headers: &[String],
) -> Option<CorsDecision> {
    let console_origin = config
        .ui
        .public_hostname
        .as_deref()
        .map(|host| format!("{}://{host}", config.ui.public_scheme.as_str()));
    if console_origin.as_deref() == Some(origin)
        && method == "PUT"
        && requested_headers
            .iter()
            .all(|header| header.eq_ignore_ascii_case("content-type"))
    {
        return Some(CorsDecision {
            expose_headers: "etag, x-amz-request-id".to_string(),
            max_age_seconds: 3600,
        });
    }
    rules.iter().find_map(|rule| {
        let origin_allowed = rule
            .allowed_origins
            .iter()
            .any(|pattern| cors_pattern_matches(pattern, origin));
        let method_allowed = rule
            .allowed_methods
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(method));
        let headers_allowed = requested_headers.iter().all(|header| {
            rule.allowed_headers.iter().any(|allowed| {
                cors_pattern_matches(&allowed.to_ascii_lowercase(), &header.to_ascii_lowercase())
            })
        });
        (origin_allowed && method_allowed && headers_allowed).then(|| CorsDecision {
            expose_headers: rule.expose_headers.join(", "),
            max_age_seconds: rule.max_age_seconds.unwrap_or(0),
        })
    })
}

async fn s3_cors_middleware(
    State(state): State<CorsMiddlewareState>,
    request: Request<Body>,
    next: Next,
) -> Response {
    let origin = request
        .headers()
        .get("origin")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let bucket = request
        .uri()
        .path()
        .trim_start_matches('/')
        .split('/')
        .next()
        .filter(|bucket| !bucket.is_empty());
    let rules = match bucket {
        Some(bucket) => state
            .store
            .bucket_meta(bucket)
            .await
            .map(|meta| meta.cors)
            .unwrap_or_default(),
        None => Vec::new(),
    };
    let requested_method = if request.method() == axum::http::Method::OPTIONS {
        request
            .headers()
            .get("access-control-request-method")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
    } else {
        request.method().as_str()
    };
    let requested_headers = request
        .headers()
        .get("access-control-request-headers")
        .and_then(|value| value.to_str().ok())
        .map(|value| {
            value
                .split(',')
                .map(|header| header.trim().to_string())
                .filter(|header| !header.is_empty())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let decision = origin.as_deref().and_then(|origin| {
        cors_rule_decision(
            &state.config,
            &rules,
            origin,
            requested_method,
            &requested_headers,
        )
    });
    if request.method() == axum::http::Method::OPTIONS {
        let (Some(origin), Some(decision)) = (origin.as_deref(), decision.as_ref()) else {
            return Response::builder()
                .status(StatusCode::FORBIDDEN)
                .body(Body::empty())
                .expect("static CORS denial is valid");
        };
        return Response::builder()
            .status(StatusCode::NO_CONTENT)
            .header("access-control-allow-origin", origin)
            .header("access-control-allow-methods", requested_method)
            .header("access-control-allow-headers", requested_headers.join(", "))
            .header("access-control-max-age", decision.max_age_seconds)
            .header("vary", "Origin")
            .body(Body::empty())
            .expect("static CORS response is valid");
    }
    let mut response = next.run(request).await;
    if let (Some(origin), Some(decision)) = (origin.as_deref(), decision.as_ref()) {
        if let Ok(value) = HeaderValue::from_str(origin) {
            response.headers_mut().insert("access-control-allow-origin", value);
            if let Ok(value) = HeaderValue::from_str(&decision.expose_headers) {
                response
                    .headers_mut()
                    .insert("access-control-expose-headers", value);
            }
            response
                .headers_mut()
                .append("vary", HeaderValue::from_static("Origin"));
        }
    }
    response
}

/// Virtual-hosted-style addressing: when `auth.public_hostname` is configured
/// and a request arrives for `<bucket>.<public_hostname>`, the bucket named by
/// the Host header is folded into the request path (`/key` → `/<bucket>/key`)
/// so routing and policy evaluation see the one canonical path-style shape.
/// The bucket-less path the client signed is preserved in a
/// [`HostStyleRewrite`] extension for SigV4 verification. Requests whose Host
/// is the bare public hostname (or anything else — IPs, internal names) pass
/// through unchanged as path-style.
async fn host_style_middleware(
    State(config): State<Arc<AppConfig>>,
    mut request: Request<Body>,
    next: Next,
) -> Response {
    if let Some(bucket) = host_style_bucket(&config, &request) {
        let original_path = request.uri().path().to_string();
        let query = request
            .uri()
            .query()
            .map(|q| format!("?{q}"))
            .unwrap_or_default();
        let rewritten = format!("/{bucket}{original_path}{query}");
        let mut parts = request.uri().clone().into_parts();
        match rewritten.parse::<axum::http::uri::PathAndQuery>() {
            Ok(pq) => {
                parts.path_and_query = Some(pq);
                if let Ok(uri) = axum::http::Uri::from_parts(parts) {
                    request.extensions_mut().insert(HostStyleRewrite { original_path });
                    *request.uri_mut() = uri;
                }
            }
            Err(_) => {}
        }
    }
    next.run(request).await
}

/// The bucket a virtual-hosted-style request addresses, or `None` for
/// path-style. Host-style means the Host header (port ignored) is a strict
/// subdomain of `auth.public_hostname`: `bucket.s3.example.com` for a
/// configured `s3.example.com`. Health and metrics endpoints keep their
/// meaning on every host.
fn host_style_bucket(config: &AppConfig, request: &Request<Body>) -> Option<String> {
    let domain = strip_host_port(config.auth.public_hostname.as_deref()?).to_ascii_lowercase();
    if domain.is_empty() {
        return None;
    }
    let path = request.uri().path();
    if is_probe_path(path) {
        return None;
    }
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .or_else(|| request.uri().host())?;
    let host = strip_host_port(host).to_ascii_lowercase();
    let bucket = host.strip_suffix(&domain)?.strip_suffix('.')?;
    if bucket.is_empty() {
        return None;
    }
    Some(bucket.to_string())
}

/// The exact health/metrics paths the router serves itself (unauthenticated
/// for GET/HEAD). Anything else under `/minio/` is an ordinary bucket path.
pub(crate) fn is_probe_path(path: &str) -> bool {
    matches!(
        path,
        "/minio/health/live"
            | "/minio/health/ready"
            | "/minio/v2/metrics/cluster"
            | "/minio/v2/metrics/node"
            | "/minio/v2/metrics/bucket"
            | "/minio/v2/metrics/resource"
            | "/minio/prometheus/metrics"
    )
}

/// Rejects a request that names any query parameter twice (compared after
/// percent-decoding, as the router compares them). Authorization and dispatch
/// each read the query; with a repeated parameter they could each pick a
/// different occurrence (`?prefix=a&prefix=b`, `?uploadId=x&%75ploadId=y`), so
/// such a request is refused before either runs. S3 defines no operation that
/// repeats a query parameter.
async fn reject_duplicate_query_params(request: Request<Body>, next: Next) -> Response {
    if let Some(name) = duplicate_query_param(request.uri().query().unwrap_or("")) {
        return s3_error(
            StatusCode::BAD_REQUEST,
            "InvalidArgument",
            format!("Query parameter {name} is specified more than once"),
            request.uri().path(),
        );
    }
    next.run(request).await
}

pub(crate) fn duplicate_query_param(raw: &str) -> Option<String> {
    let mut seen = std::collections::HashSet::new();
    raw.split('&')
        .filter(|part| !part.is_empty())
        .map(|part| percent_decode(part.split('=').next().unwrap_or("")))
        .find(|key| !seen.insert(key.clone()))
}

/// `host[:port]` → `host` (bracketed IPv6 literals keep their brackets off).
fn strip_host_port(host: &str) -> &str {
    if let Some(rest) = host.strip_prefix('[') {
        return rest.split(']').next().unwrap_or(rest);
    }
    host.rsplit_once(':').map(|(h, _)| h).unwrap_or(host)
}

/// Registers each request as an active task while its handler runs, so the
/// server always has an accurate view of in-flight work. The [`TaskGuard`]
/// deregisters on completion — success, error, or panic.
async fn task_registry_middleware(
    State(tasks): State<Arc<registry::TaskRegistry>>,
    mut request: Request<Body>,
    next: Next,
) -> Response {
    let request_id = request
        .extensions()
        .get::<RequestId>()
        .map(|id| id.0.clone())
        .unwrap_or_default();
    let method = request.method().clone();
    let is_copy = request.headers().contains_key("x-amz-copy-source");
    let (op, target) = operation_and_target(&method, request.uri(), is_copy);
    // Make the registry reachable by handlers that spawn their own jobs
    // (e.g. the rebuild-index admin verb).
    request.extensions_mut().insert(tasks.clone());
    let guard = tasks.register(request_id, registry::TaskKind::S3, op, target);
    let progress = guard.progress();
    let cancel = guard.cancel_token();

    // Uploads: total from the declared length, bytes counted as the request body
    // streams into the handler (the guard is held across `next.run`). A cancel
    // errors the stream mid-transfer — the handler's staging write fails and is
    // reclaimed by the sweeper, exactly like a client disconnect. Once the body
    // is fully read the stream is exhausted, so the atomic publish + SQLite
    // commit that follows can no longer be interrupted.
    if matches!(method, Method::PUT | Method::POST) {
        if let Some(total) = header_value(request.headers(), "x-amz-decoded-content-length")
            .or_else(|| header_value(request.headers(), header::CONTENT_LENGTH.as_str()))
            .and_then(|v| v.parse::<u64>().ok())
        {
            progress.set_total(total);
        }
        let counting = progress.clone();
        let cancel = cancel.clone();
        let (parts, body) = request.into_parts();
        let counted = body.into_data_stream().map(move |result| {
            if cancel.is_cancelled() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    "upload cancelled by operator",
                ));
            }
            match result {
                Ok(chunk) => {
                    counting.add_done(chunk.len() as u64);
                    Ok(chunk)
                }
                Err(err) => Err(std::io::Error::new(std::io::ErrorKind::Other, err.to_string())),
            }
        });
        request = Request::from_parts(parts, Body::from_stream(counted));
    }

    let response = next.run(request).await;

    // Downloads: keep the task registered while the body streams to the client
    // (the guard rides inside the response stream), count bytes out, and stop
    // sending on cancel.
    if method == Method::GET && response.status().is_success() {
        if let Some(total) = response
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok())
        {
            progress.set_total(total);
        }
        let (parts, body) = response.into_parts();
        let counted = body.into_data_stream().map(move |result| {
            // `guard` is moved in here, so the task stays active until the last
            // byte is sent (or the client disconnects and the stream drops).
            let _hold = &guard;
            if cancel.is_cancelled() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    "download cancelled by operator",
                ));
            }
            match result {
                Ok(chunk) => {
                    progress.add_done(chunk.len() as u64);
                    Ok(chunk)
                }
                Err(err) => Err(std::io::Error::new(std::io::ErrorKind::Other, err.to_string())),
            }
        });
        return Response::from_parts(parts, Body::from_stream(counted));
    }
    drop(guard);
    response
}

async fn health_live() -> Response {
    empty_response(StatusCode::OK)
}

async fn metrics_endpoint() -> Response {
    let body = "# HELP rusts3_up RustS3 compatibility metrics endpoint\n# TYPE rusts3_up gauge\nrusts3_up 1\n";
    let mut response = (StatusCode::OK, body).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; version=0.0.4"),
    );
    response
}

// ─── Request tracing / logging middleware ─────────────────────────────────────

/// A per-request correlation id, injected at the very top of the pipeline so
/// every downstream layer (auth, handlers) and every log line can be traced
/// back to a single request. Surfaced to clients as `x-amz-request-id`.
#[derive(Clone, Debug)]
pub(crate) struct RequestId(pub String);

fn new_request_id() -> String {
    use rand::Rng;
    let mut bytes = [0u8; 8];
    rand::rng().fill_bytes(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

async fn log_middleware(mut request: Request<Body>, next: Next) -> Response {
    let method = request.method().clone();
    let uri = request.uri().clone();
    let is_copy = request.headers().contains_key("x-amz-copy-source");
    // Who is asking: the PROXY protocol client when the connection came through
    // a balancer, a private proxy's X-Forwarded-For, else the TCP peer.
    let from = auth::client_ip(request.extensions(), request.headers()).unwrap_or_else(|| "-".to_string());
    // Inject the request id before anything else runs, so auth decisions and
    // handler logs can all reference it.
    let request_id = new_request_id();
    request
        .extensions_mut()
        .insert(RequestId(request_id.clone()));
    log::debug!("[{request_id}] -> {method} {uri} dispatching");
    let put_decoded_content_length = if method == Method::PUT {
        header_value(request.headers(), "x-amz-decoded-content-length")
            .or_else(|| header_value(request.headers(), header::CONTENT_LENGTH.as_str()))
    } else {
        None
    };
    let put_request_bytes = Arc::new(AtomicU64::new(0));
    let request = if method == Method::PUT {
        let counted_bytes = put_request_bytes.clone();
        let (parts, body) = request.into_parts();
        let counted_body = body.into_data_stream().inspect_ok(move |bytes| {
            counted_bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
        });
        Request::from_parts(parts, Body::from_stream(counted_body))
    } else {
        request
    };
    let start = std::time::Instant::now();
    let mut response = next.run(request).await;
    let elapsed_ms = start.elapsed().as_millis();
    let status = response.status();
    // Echo the correlation id back to the client and ensure it's on the
    // response for anything downstream that inspects headers.
    if let Ok(value) = HeaderValue::from_str(&request_id) {
        response.headers_mut().insert("x-amz-request-id", value);
    }
    let content_length = log_content_length(
        &method,
        put_decoded_content_length.as_deref(),
        put_request_bytes.load(Ordering::Relaxed),
        response.headers(),
    );
    let actor = response
        .extensions()
        .get::<OperationActor>()
        .cloned()
        .unwrap_or_default()
        .label();
    let (operation, target) = operation_and_target(&method, &uri, is_copy);
    // Object keys may carry newlines; keep one request on one log line.
    let target = logging::escape_control(&target).into_owned();
    let result = if matches!(
        response.extensions().get::<OperationDisposition>(),
        Some(OperationDisposition::Partial)
    ) {
        "PARTIAL".to_string()
    } else if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        "Denied".to_string()
    } else if status.is_success() || status.is_redirection() {
        "OK".to_string()
    } else {
        format!("ERROR({})", status.as_u16())
    };
    let measure = response
        .extensions()
        .get::<OperationMeasure>()
        .map(format_operation_measure)
        .or_else(|| {
            matches!(operation, "UPLOAD" | "UPLOAD_PART" | "COPY")
                .then(|| format!("{content_length} bytes"))
        })
        .or_else(|| {
            (operation == "DOWNLOAD" && content_length != "-")
                .then(|| format!("{content_length} bytes"))
        })
        .unwrap_or_default();
    let suffix = if measure.is_empty() {
        format!("in {elapsed_ms}ms")
    } else {
        format!("{measure} in {elapsed_ms}ms")
    };
    if status.is_client_error() || status.is_server_error() {
        log::warn!(target: logging::TARGET_AUDIT, "[{request_id}] {actor} {operation} {target} {result} {suffix} from={from}");
    } else {
        log::info!(target: logging::TARGET_AUDIT, "[{request_id}] {actor} {operation} {target} {result} {suffix} from={from}");
    }
    response
}

fn operation_and_target(
    method: &Method,
    uri: &axum::http::Uri,
    is_copy: bool,
) -> (&'static str, String) {
    let path = percent_decode(uri.path());
    let trimmed = path.trim_start_matches('/');
    let (bucket, key) = trimmed
        .split_once('/')
        .map(|(bucket, key)| (bucket, Some(key)))
        .unwrap_or((trimmed, None));
    let query = parse_s3_query(uri.query().unwrap_or(""));
    if bucket.is_empty() {
        return ("LIST_BUCKETS", "/".to_string());
    }
    if key.is_none() || key == Some("") {
        if *method == Method::PUT {
            if query.contains_key("versioning") {
                return ("PUT_BUCKET_VERSIONING", format!("/{bucket}"));
            }
            return ("CREATE_BUCKET", format!("/{bucket}"));
        }
        if *method == Method::DELETE {
            return ("DELETE_BUCKET", format!("/{bucket}"));
        }
        if *method == Method::POST && query.contains_key("delete") {
            return ("DELETE_OBJECTS", format!("/{bucket}"));
        }
        if *method == Method::POST && query.contains_key("rebuildIndex") {
            return ("REBUILD_INDEX", format!("/{bucket}"));
        }
        if *method == Method::GET {
            let prefix = query.get("prefix").map(String::as_str).unwrap_or("");
            let target = if prefix.is_empty() {
                format!("/{bucket}/")
            } else {
                format!("/{bucket}/{prefix}")
            };
            if query.contains_key("uploads") {
                return ("LIST_MULTIPART_UPLOADS", target);
            }
            if query.contains_key("versions") {
                return ("LIST_VERSIONS", target);
            }
            if query.contains_key("location") {
                return ("GET_BUCKET_LOCATION", format!("/{bucket}"));
            }
            if query.contains_key("versioning") {
                return ("GET_BUCKET_VERSIONING", format!("/{bucket}"));
            }
            // A reader of the bucket's changelog — often a replication link
            // long-polling, so it is in flight most of the time.
            if query.contains_key(notify::read::QUERY_SNAPSHOT) {
                return ("CHANGELOG", format!("/{bucket}/ changelog snapshot"));
            }
            if query.contains_key(notify::read::QUERY_CHANGELOG) {
                return ("CHANGELOG", format!("/{bucket}/ changelog"));
            }
            if query.contains_key(replication::peer::QUERY_ACCESS) {
                return ("ACCESS_CHECK", format!("/{bucket}"));
            }
            return ("LIST", target);
        }
        if *method == Method::HEAD {
            return ("HEAD_BUCKET", format!("/{bucket}"));
        }
    }
    let target = path;
    match *method {
        Method::PUT if is_copy && query.contains_key("partNumber") => (
            "COPY_PART",
            format!("{target} (part {})", query["partNumber"]),
        ),
        Method::PUT if is_copy => ("COPY", target),
        Method::PUT if query.contains_key("partNumber") => (
            "UPLOAD_PART",
            format!("{target} (part {})", query["partNumber"]),
        ),
        Method::PUT => ("UPLOAD", target),
        Method::GET if query.contains_key("uploadId") => ("LIST_PARTS", target),
        Method::GET => ("DOWNLOAD", target),
        Method::HEAD => ("HEAD", target),
        Method::DELETE if query.contains_key("uploadId") => ("ABORT_MULTIPART", target),
        Method::DELETE => ("DELETE", target),
        Method::POST if query.contains_key("uploads") => ("CREATE_MULTIPART", target),
        Method::POST if query.contains_key("uploadId") => ("COMPLETE_MULTIPART", target),
        Method::POST => ("POST", target),
        _ => ("S3", target),
    }
}

fn format_operation_measure(measure: &OperationMeasure) -> String {
    match measure {
        OperationMeasure::Bytes(bytes) => format!("{bytes} bytes"),
        OperationMeasure::Objects(objects) => format!("{objects} objects"),
        OperationMeasure::Buckets(buckets) => format!("{buckets} buckets"),
        OperationMeasure::Uploads(uploads) => format!("{uploads} uploads"),
        OperationMeasure::Parts(parts) => format!("{parts} parts"),
    }
}

fn log_content_length(
    method: &Method,
    put_decoded_content_length: Option<&str>,
    put_request_bytes: u64,
    response_headers: &HeaderMap,
) -> String {
    if method == Method::PUT {
        return put_decoded_content_length
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| put_request_bytes.to_string());
    }
    header_value(response_headers, header::CONTENT_LENGTH.as_str()).unwrap_or_else(|| "-".into())
}

fn header_value(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned)
}

/// RAII marker for one in-flight transfer; dropping it (stream finished,
/// client disconnected, handler done) decrements the gauge.
pub(crate) struct ActiveTransferGuard {
    metrics: Arc<TrafficMetrics>,
    is_get: bool,
}

impl Drop for ActiveTransferGuard {
    fn drop(&mut self) {
        let counter = if self.is_get {
            &self.metrics.active_gets
        } else {
            &self.metrics.active_puts
        };
        counter.fetch_sub(1, Ordering::Relaxed);
    }
}

async fn traffic_metrics_middleware(
    State(metrics): State<Arc<TrafficMetrics>>,
    request: Request<Body>,
    next: Next,
) -> Response {
    let (parts, body) = request.into_parts();
    metrics.add_request(&parts.method);
    // An upload is "active" while its request body streams in.
    let put_guard = (parts.method == Method::PUT).then(|| metrics.begin_put());
    let counted_metrics = metrics.clone();
    let counted_body = body.into_data_stream().inspect_ok(move |bytes| {
        let _hold = &put_guard;
        counted_metrics.add_in(bytes.len() as u64);
    });
    let request = Request::from_parts(parts, Body::from_stream(counted_body));

    let is_get = request.method() == Method::GET;
    let response = next.run(request).await;
    let (parts, body) = response.into_parts();
    // A download is "active" while its response body streams out.
    let get_guard = is_get.then(|| metrics.begin_get());
    let counted_metrics = metrics.clone();
    let counted_body = body.into_data_stream().inspect_ok(move |bytes| {
        let _hold = &get_guard;
        counted_metrics.add_out(bytes.len() as u64);
    });
    Response::from_parts(parts, Body::from_stream(counted_body))
}

// ─── Server entry point ───────────────────────────────────────────────────────

/// ` as uid N` for the permission-denied explanation; Unix only, where the
/// ownership of a mounted volume is what goes wrong.
#[cfg(unix)]
fn running_as() -> String {
    format!(" as uid {}", rustix::process::geteuid().as_raw())
}
#[cfg(not(unix))]
fn running_as() -> String {
    String::new()
}

#[cfg(unix)]
fn ownership_hint() -> String {
    let (uid, gid) = (rustix::process::geteuid().as_raw(), rustix::process::getegid().as_raw());
    format!(
        " If this is a mounted volume, give that uid ownership of it \
         (chown -R {uid}:{gid} <host path>) or run the container with a matching --user."
    )
}
#[cfg(not(unix))]
fn ownership_hint() -> String {
    String::new()
}

/// Takes an exclusive advisory lock on `<root>/.rusts3.lock` and refuses to
/// start if another process holds it. The returned handle must stay alive
/// for the process lifetime — dropping it releases the lock.
fn acquire_process_lock(root: &FsPath) -> Result<std::fs::File, Box<dyn std::error::Error>> {
    // Name the directory in any failure here. This is the first thing that
    // touches the data root, so it is where a container with a wrongly-owned
    // volume fails — and a bare "Permission denied (os error 13)" tells the
    // operator nothing about which path or whose uid is the problem.
    let explain = |action: &str, err: std::io::Error| -> Box<dyn std::error::Error> {
        if err.kind() == std::io::ErrorKind::PermissionDenied {
            format!(
                "cannot {action} the data directory {}{}: {err}.{}",
                root.display(),
                running_as(),
                ownership_hint(),
            )
            .into()
        } else {
            format!("cannot {action} the data directory {}: {err}", root.display()).into()
        }
    };
    std::fs::create_dir_all(root).map_err(|err| explain("create", err))?;
    let lock_path = root.join(".rusts3.lock");
    let file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .open(&lock_path)
        .map_err(|err| explain("write to", err))?;
    // Advisory exclusive lock, released when the handle is dropped (or the
    // process dies). `flock(2)` on Unix, `LockFileEx` on Windows.
    if let Err(err) = file.try_lock() {
        return Err(format!(
            "data directory {} is locked by another rusts3 process (locking {} failed: {err}); \
             exactly one process may own a data directory",
            root.display(),
            lock_path.display()
        )
        .into());
    }
    log::info!("acquired process lock on {}", lock_path.display());
    Ok(file)
}

/// Starts the S3 server and blocks until shutdown.
///
/// Spawns a bounded background maintenance task for targeted visibility repair,
/// staging cleanup, and trash cleanup. Responds to SIGINT (Ctrl-C) by
/// cancelling all background tasks and draining in-flight HTTP requests before
/// returning.
pub async fn serve(config: S3HttpConfig) -> Result<(), Box<dyn std::error::Error>> {
    config.app_config.validate().map_err(|message| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, message)
    })?;
    // Exactly one process may own a data directory: the per-key in-memory
    // locks are only meaningful under that assumption.
    let _process_lock = acquire_process_lock(FsPath::new(&config.root))?;
    // Databases from <= 0.8 are RocksDB, which this build cannot read. Refuse
    // to start rather than come up with an empty IAM or rebuild indexes over
    // them (losing their changelogs): rusts3-migrate converts them.
    crate::storage::kv::ensure_migrated(FsPath::new(&config.root))
        .map_err(|message| std::io::Error::new(std::io::ErrorKind::InvalidData, message))?;

    let store = LocalObjectStore::from_storage_config(&config.root, &config.app_config.storage);
    // Site identity and version-stamp clock, before anything can write.
    store.init_site(config.app_config.server.site_name.as_deref())?;
    let shutdown = store.shutdown_token();
    let metrics = Arc::new(TrafficMetrics::default());
    // One registry of in-flight work, shared by the HTTP handlers and the
    // background jobs, so "what is the server doing right now" has one answer.
    let tasks = registry::TaskRegistry::new();

    // Buckets with a missing or legacy-schema index rebuild in the
    // background; they serve 503 SlowDown until their rebuild completes.
    // Launch a registry-tracked rebuild job for every bucket whose index is
    // missing or outdated, so a long startup rebuild is visible like any other
    // in-flight work.
    match store.buckets_needing_rebuild().await {
        Ok(buckets) => {
            for bucket in buckets {
                log::warn!("startup rebuild bucket={bucket} reason=missing_or_outdated_index");
                jobs::rebuild_index::spawn(store.clone(), bucket, tasks.clone());
            }
        }
        Err(err) => log::warn!("startup rebuild scan failed error={err}"),
    }

    // Storage layouts: refuse to start on a layout a newer build wrote; a
    // bucket whose upgrade was started and interrupted resumes it now,
    // behind its 503 gate (it serves nothing until it is stable). Buckets on
    // an older layout keep serving until an operator upgrades them.
    for (bucket, layout) in store.check_layouts().await? {
        jobs::migrate_layout::spawn(
            store.clone(),
            bucket,
            layout,
            tasks.clone(),
            shutdown.child_token(),
            std::time::Duration::from_secs(config.app_config.sweeper.interval_secs.max(1)),
        );
    }

    // Startup intent drain: resolve every crash-leftover intent before
    // serving. O(operations in flight at crash time) — milliseconds.
    match store.list_buckets().await {
        Ok(buckets) => {
            for (bucket, _) in &buckets {
                match store.drain_intents(bucket).await {
                    Ok(0) => {}
                    Ok(n) => log::info!("startup intent drain bucket={bucket} resolved={n}"),
                    Err(StorageError::BucketRebuilding(_)) => {
                        // Rebuild produces a fresh (empty) intent table.
                    }
                    Err(err) => log::warn!("startup intent drain failed bucket={bucket} error={err}"),
                }
            }
        }
        Err(err) => log::warn!("startup intent drain failed to list buckets error={err}"),
    }

    // Cancel all background tasks on SIGINT or SIGTERM.
    //
    // SIGTERM matters more than it looks: it is what `docker stop`,
    // `systemctl stop` and Kubernetes send. In a container the entrypoint is
    // PID 1, and the kernel does not apply *default* signal dispositions to
    // PID 1 — so a SIGTERM with no explicit handler is silently discarded and
    // the runtime kills the process ten seconds later instead. Handling it here
    // is what makes a container stop cleanly rather than always being SIGKILLed.
    let shutdown_sig = shutdown.clone();
    tokio::spawn(async move {
        log::info!("shutdown signal watcher task started");
        let reason = wait_for_shutdown_signal().await;
        log::info!("{reason} received — shutting down");
        shutdown_sig.cancel();
        log::info!("shutdown signal watcher task completed");
    });

    if config.app_config.logging.enable_bandwidth_report {
        let metrics_shutdown = shutdown.clone();
        let metrics_for_task = metrics.clone();
        tokio::spawn(async move {
            log::info!("traffic metrics task started interval_secs=10");
            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(10));
            let mut previous = TrafficSnapshot::default();
            interval.tick().await; // discard immediate first tick
            loop {
                tokio::select! {
                    _ = metrics_shutdown.cancelled() => {
                        log::info!("traffic metrics task stopping");
                        break;
                    }
                    _ = interval.tick() => {
                        let snapshot = metrics_for_task.snapshot();
                        let delta = snapshot.saturating_sub(previous);
                        previous = snapshot;
                        log::info!(
                            "traffic bytes_in={} bytes_out={} bytes_in_rate={}/s bytes_out_rate={}/s",
                            human_bytes(snapshot.bytes_in),
                            human_bytes(snapshot.bytes_out),
                            human_bytes(delta.bytes_in / 10),
                            human_bytes(delta.bytes_out / 10),
                        );
                        log::info!(
                            "traffic requests total={} get={} put={} head={} delete={} post={} other={} total_qps={}",
                            snapshot.request_total(),
                            snapshot.get_requests,
                            snapshot.put_requests,
                            snapshot.head_requests,
                            snapshot.delete_requests,
                            snapshot.post_requests,
                            snapshot.other_requests,
                            qps(delta.request_total()),
                        );
                    }
                }
            }
        });
    } else {
        log::info!("traffic metrics task disabled by config");
    }

    // Maintenance jobs: each single-purpose job runs on its own interval in its
    // own loop, so they never overlap (a loop awaits its run before the next
    // tick) and can be tuned to different frequencies. Each gets a cancellation
    // token that is a child of the process shutdown token, so a run can be
    // cancelled centrally (or all at once at shutdown), and each registers in
    // the task registry while it runs.
    spawn_maintenance_jobs(
        store.clone(),
        config.app_config.sweeper.clone(),
        shutdown.clone(),
        tasks.clone(),
    );

    // IAM store (admin.sqlite at the data root, outside any bucket) backs
    // runtime-managed users/keys/policies; built-in admin users come from
    // the config and are immutable at runtime.
    let iam = IamStore::open(FsPath::new(&config.root)).await?;
    // Pre-mint the hidden console signing key (`RSWEB_…`) for every built-in
    // admin at startup, via the same idempotent get-or-create path IAM users
    // hit lazily. Guarantees root always has a stable key for share links,
    // rather than creating it on the first presign. The secret is never exposed.
    for user in &config.app_config.auth.users {
        if let Err(err) = iam.web_key_for(&user.user, true).await {
            log::warn!(
                "could not pre-mint console signing key for built-in user {}: {err}",
                user.user
            );
        }
    }
    // "Last used" stamps for access keys: their own database (high-churn,
    // derived — not part of the IAM export), updated in memory on the request
    // path and flushed in the background.
    // Changelog subscriptions (webhooks + replication tokens) live in the
    // admin database; the service runs whether or not the UI is enabled.
    let notify = notify::NotifyService::start(
        store.clone(),
        notify::db::NotifyDb::new(iam.admin_db()),
        config.app_config.webhooks.clone(),
        config.app_config.changelog.clone(),
        shutdown.clone(),
    )
    .await
    .map_err(|err| std::io::Error::other(err.to_string()))?;
    // Replication links: workers pulling peers' buckets into local ones.
    let replication = replication::ReplicationService::start(
        store.clone(),
        replication::db::LinkDb::new(iam.admin_db()),
        {
            // A link acts here as its local access key.
            let auth = AuthState { config: config.app_config.clone(), iam: Some(iam.clone()), usage: None };
            replication::LocalAuth(Arc::new(move |access_key| auth.identity_of_key(access_key)))
        },
        replication::Timing {
            check_interval: std::time::Duration::from_secs(config.app_config.replication.check_interval_secs.max(1)),
            stale_after: std::time::Duration::from_secs(config.app_config.replication.worker_stale_secs.max(30)),
            max_checkpoint_age: std::time::Duration::from_secs(config.app_config.changelog.tombstone_days.max(1) * 86_400),
            long_poll: std::time::Duration::from_secs(20),
            parallelism: config.app_config.replication.parallelism.clamp(1, 256),
            lease_renew: std::time::Duration::from_secs(5),
            fatal_pause: std::time::Duration::from_secs(30),
        },
        shutdown.clone(),
    )
    .await
    .map_err(|err| std::io::Error::other(err.to_string()))?;
    let key_usage = key_usage::KeyUsageStore::open(FsPath::new(&config.root)).await?;
    key_usage.spawn_flusher(shutdown.clone());
    let auth_state = AuthState {
        config: config.app_config.clone(),
        iam: Some(iam.clone()),
        usage: Some(key_usage.clone()),
    };

    // Management UI on its own port: web logins (user/password) only —
    // completely separate from the access-key-authenticated S3 API.
    if config.app_config.ui.enabled {
        // Storage-scan history lives in its own database, deliberately not a
        // family of admin.redb: IAM is exported/imported as one unit and
        // scan reports have no business travelling with it.
        let scans = jobs::perf_scan::ScanService::new(
            scan_store::ScanStore::open(FsPath::new(&config.root)).await?,
        );
        // Runtime stats: its own time-series database and a 5s sampler feeding
        // it. Disabled by config means no store is opened and no sampler runs;
        // the UI endpoint then reports the feature as off.
        let stats = if config.app_config.stats.enabled {
            let stats_db = stats_store::StatsStore::open(FsPath::new(&config.root)).await?;
            sysstat::spawn_sampler(
                stats_db.clone(),
                metrics.clone(),
                config.app_config.stats.clone(),
                shutdown.clone(),
            );
            Some(stats_db)
        } else {
            log::info!("runtime stats disabled by config");
            None
        };
        let ui_state = ui::UiState {
            store: store.clone(),
            iam,
            key_usage: key_usage.clone(),
            config: config.app_config.clone(),
            metrics: metrics.clone(),
            tasks: tasks.clone(),
            scans,
            stats,
            notify: Some(notify.clone()),
            replication: Some(replication.clone()),
        };
        let ui_bind = format!(
            "{}:{}",
            config
                .app_config
                .ui
                .bind_address
                .clone()
                .unwrap_or_else(|| config.address.ip().to_string()),
            config.app_config.ui.bind_port
        );
        let ui_listener = tokio::net::TcpListener::bind(&ui_bind).await?;
        let ui_shutdown = shutdown.clone();
        log::info!("management UI listening on {ui_bind}");
        let ui_proxy_protocol = config.app_config.server.proxy_protocol;
        tokio::spawn(async move {
            if let Err(err) = proxy_protocol::serve(
                ui_listener,
                ui::router(ui_state),
                ui_shutdown,
                ui_proxy_protocol,
                "management UI",
            )
            .await
            {
                log::error!("management UI server error: {err}");
            }
        });
    }

    let app = router_with_notify(store, auth_state, metrics, tasks, Some(notify.clone()));
    let listener = tokio::net::TcpListener::bind(config.address).await?;
    let drain = shutdown.clone();
    // Our own accept loop rather than `axum::serve`: it reads an optional PROXY
    // protocol header off each connection, and gives every request the
    // resulting client address as connect info (access keys' "last used from").
    let server = proxy_protocol::serve(
        listener,
        app,
        shutdown.clone(),
        config.app_config.server.proxy_protocol,
        "S3 API",
    );

    // Graceful shutdown waits for in-flight connections, and an idle keep-alive
    // connection is indistinguishable from a busy one — so a single client
    // holding a socket open could keep the process alive indefinitely. Bound
    // it: a container runtime gives us ten seconds before SIGKILL, so we take
    // rather less than that and then go. Nothing is lost by leaving early —
    // writes are committed before they are acknowledged.
    let serve = async {
        tokio::select! {
            result = server => result,
            _ = drain_deadline(drain) => {
                log::warn!(
                    "connections still open {}s after the shutdown signal — exiting anyway",
                    SHUTDOWN_DRAIN_GRACE.as_secs()
                );
                Ok(())
            }
        }
    };
    // The background services stop with the signal too: alongside the
    // drain, wait (the same grace) for their workers to end rather than
    // leave them mid-step when the process goes.
    let services = {
        let signalled = shutdown.clone();
        async move {
            signalled.cancelled().await;
            tokio::join!(replication.shutdown(SHUTDOWN_DRAIN_GRACE), notify.shutdown(SHUTDOWN_DRAIN_GRACE));
        }
    };
    let (served, ()) = tokio::join!(serve, services);
    served?;
    // The flusher stopped with the shutdown signal; write out whatever was
    // stamped while connections drained.
    if let Err(err) = key_usage.flush().await {
        log::warn!("could not persist access key usage at shutdown: {err}");
    }
    log::info!("rusts3-v2 shutdown complete");
    Ok(())
}

/// How long to let in-flight connections drain after a shutdown signal before
/// exiting regardless. Comfortably inside the ten seconds a container runtime
/// allows between SIGTERM and SIGKILL.
const SHUTDOWN_DRAIN_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

/// Resolves once shutdown has been signalled *and* the drain grace has elapsed.
async fn drain_deadline(shutdown: tokio_util::sync::CancellationToken) {
    shutdown.cancelled().await;
    tokio::time::sleep(SHUTDOWN_DRAIN_GRACE).await;
}

/// Resolves on the first shutdown signal, naming it for the log.
async fn wait_for_shutdown_signal() -> &'static str {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = match signal(SignalKind::terminate()) {
            Ok(stream) => stream,
            Err(err) => {
                log::warn!("cannot listen for SIGTERM ({err}); SIGINT only");
                tokio::signal::ctrl_c().await.ok();
                return "SIGINT";
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => "SIGINT",
            _ = term.recv() => "SIGTERM",
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await.ok();
        "SIGINT"
    }
}

/// Spawns one scheduler loop per maintenance job. Each loop runs its job on an
/// interval, never overlapping (it awaits each run before the next tick), under
/// a cancellation token that is a child of the process shutdown token — so the
/// whole set stops at shutdown and each job can later be cancelled on its own.
fn spawn_maintenance_jobs(
    store: LocalObjectStore,
    cfg: self::config::SweeperConfig,
    shutdown: tokio_util::sync::CancellationToken,
    tasks: Arc<registry::TaskRegistry>,
) {
    macro_rules! spawn_job {
        ($name:expr, $run:path) => {{
            let store = store.clone();
            let cfg = cfg.clone();
            let cancel = shutdown.child_token();
            let tasks = tasks.clone();
            tokio::spawn(async move {
                log::info!("job scheduler started job={} interval_secs={}", $name, cfg.interval_secs);
                let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(
                    cfg.interval_secs.max(1),
                ));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    tokio::select! {
                        _ = cancel.cancelled() => {
                            log::info!("job scheduler stopping job={}", $name);
                            break;
                        }
                        _ = interval.tick() => {
                            let run_id = new_request_id();
                            let fut = $run(&store, &cfg, &cancel, &tasks, &run_id);
                            if futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(fut)).await.is_err() {
                                log::error!("job {} panicked run_id={run_id}; scheduler continues", $name);
                            }
                        }
                    }
                }
            });
        }};
    }
    spawn_job!("resolve_intents", jobs::resolve_intents::run_once);
    spawn_job!("delete_staging", jobs::delete_staging::run_once);
    spawn_job!("delete_trash", jobs::delete_trash::run_once);


    // Empty-directory reclaimer: its own self-paced loop rather than the fixed
    // scheduler above. It starts immediately, runs a full drain (which itself
    // re-runs passes until quiescent), then idles for `reclaim_interval_secs`.
    {
        let store = store.clone();
        let cancel = shutdown.child_token();
        let tasks = tasks.clone();
        let idle_secs = cfg.reclaim_interval_secs.max(1);
        tokio::spawn(async move {
            log::info!(
                "job scheduler started job=reclaim_dirs interval_secs={idle_secs} (starts immediately)"
            );
            loop {
                if cancel.is_cancelled() {
                    log::info!("job scheduler stopping job=reclaim_dirs");
                    break;
                }
                let run_id = new_request_id();
                let fut = jobs::reclaim::run_once(&store, &cancel, &tasks, &run_id);
                if futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(fut)).await.is_err() {
                    log::error!("job reclaim_dirs panicked run_id={run_id}; scheduler continues");
                }
                tokio::select! {
                    _ = cancel.cancelled() => {
                        log::info!("job scheduler stopping job=reclaim_dirs");
                        break;
                    }
                    _ = tokio::time::sleep(tokio::time::Duration::from_secs(idle_secs)) => {}
                }
            }
        });
    }
}

fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 6] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    let mut value = bytes as f64;
    let mut unit = 0usize;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{} {}", bytes, UNITS[unit])
    } else {
        format!("{value:.2} {}", UNITS[unit])
    }
}

fn qps(requests_in_window: u64) -> String {
    format!("{:.2}", requests_in_window as f64 / 10.0)
}

async fn list_buckets(
    State(store): State<LocalObjectStore>,
    identity: Option<Extension<Identity>>,
) -> Response {
    // No identity means auth is disabled: everything is visible. Otherwise the
    // caller gets the buckets they may have access to — all of them for root,
    // an administrator, or a policy granting `s3:ListAllMyBuckets`.
    let identity = identity.map(|Extension(identity)| identity);
    if identity.as_ref().is_some_and(|identity| !identity.may_list_buckets()) {
        return s3_error(StatusCode::FORBIDDEN, "AccessDenied", "Access Denied by user policy", "/");
    }
    match store.list_buckets().await {
        Ok(buckets) => {
            let buckets = buckets
                .into_iter()
                .filter(|(name, _)| identity.as_ref().is_none_or(|identity| identity.can_see_bucket(name)))
                .map(|(name, meta)| BucketListEntry {
                    name,
                    created_at_ms: meta.created_at_ms,
                })
                .collect::<Vec<_>>();
            let bucket_count = buckets.len();
            with_measure(
                xml_response(StatusCode::OK, list_buckets_xml(&buckets)),
                OperationMeasure::Buckets(bucket_count),
            )
        }
        Err(err) => s3_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            err.to_string(),
            "/",
        ),
    }
}

async fn bucket_route(
    State(store): State<LocalObjectStore>,
    Path(bucket): Path<String>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
    method: Method,
    request_id: Option<Extension<RequestId>>,
    identity: Option<Extension<Identity>>,
    auth_state: Option<Extension<AuthState>>,
    client_ip: Option<Extension<auth::ClientIp>>,
    tasks: Option<Extension<Arc<registry::TaskRegistry>>>,
    body: Body,
) -> Response {
    let query = parse_s3_query(raw_query.as_deref().unwrap_or(""));
    let ctx = handlers::BucketCtx {
        client_ip: client_ip.map(|Extension(ip)| ip.0),
        request_id: request_id.map(|Extension(id)| id.0).unwrap_or_default(),
        identity: identity.map(|Extension(id)| id),
        auth_state: auth_state.map(|Extension(state)| state),
        tasks: tasks.map(|Extension(tasks)| tasks),
        bucket,
        query,
        headers,
        method: method.clone(),
    };
    log::debug!(
        "[{}] handler bucket method={} {}",
        ctx.request_id,
        ctx.method,
        ctx.resource()
    );
    match method {
        Method::HEAD => handlers::head_bucket::handle(store, ctx, body).await,
        // rusts3 extension: the bucket's changelog (stateless reads; the
        // caller keeps its own position). Authorized as s3:GetBucketChangelog.
        // Read-only: any other verb is refused rather than falling through to
        // CreateBucket / DeleteBucket.
        _ if ctx.query.contains_key(notify::read::QUERY_CHANGELOG)
            || ctx.query.contains_key(notify::read::QUERY_SNAPSHOT) =>
        {
            if method != Method::GET {
                return s3_error(
                    StatusCode::METHOD_NOT_ALLOWED,
                    "MethodNotAllowed",
                    "The changelog is read-only",
                    &ctx.bucket,
                );
            }
            changelog_s3(store, ctx).await
        }
        Method::GET if ctx.query.contains_key(replication::peer::QUERY_ACCESS) => access_s3(store, ctx).await,
        Method::GET if ctx.query.contains_key("cors") => get_bucket_cors_s3(store, ctx).await,
        Method::PUT if ctx.query.contains_key("cors") => put_bucket_cors_s3(store, ctx, body).await,
        Method::GET if ctx.query.contains_key("versioning") => get_bucket_versioning_s3(store, ctx).await,
        Method::PUT if ctx.query.contains_key("versioning") => put_bucket_versioning_s3(store, ctx, body).await,
        Method::DELETE if ctx.query.contains_key("cors") => delete_bucket_cors_s3(store, ctx).await,
        // A sub-resource we do not implement must never fall through to
        // CreateBucket/DeleteBucket: `PUT /{bucket}?versioning` would be
        // answered 200 by the idempotent create (telling the client versioning
        // is on when it is not), and `DELETE /{bucket}?tagging` would delete the
        // bucket itself.
        Method::PUT | Method::DELETE if unimplemented_bucket_subresource(&ctx.query) => s3_error(
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
            "This bucket operation is not implemented",
            &ctx.bucket,
        ),
        Method::PUT => handlers::create_bucket::handle(store, ctx, body).await,
        Method::DELETE => handlers::delete_bucket::handle(store, ctx, body).await,
        Method::GET if ctx.query.contains_key("location") => {
            handlers::get_bucket_location::handle(store, ctx, body).await
        }
        Method::GET if ctx.query.contains_key("uploads") => {
            handlers::list_uploads::handle(store, ctx, body).await
        }
        Method::GET if ctx.query.contains_key("versions") => {
            handlers::list_versions::handle(store, ctx, body).await
        }
        Method::GET if known_unimplemented_bucket_query(&ctx.query) => s3_error(
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
            "This bucket operation is not implemented",
            &ctx.bucket,
        ),
        Method::GET => handlers::list_objects::handle(store, ctx, body).await,
        Method::POST if ctx.query.contains_key("delete") => {
            handlers::delete_objects::handle(store, ctx, body).await
        }
        Method::POST if ctx.query.contains_key("rebuildIndex") => {
            handlers::rebuild_index::handle(store, ctx, body).await
        }
        Method::POST if handlers::browser_post::is_form(&ctx.headers) => {
            handlers::browser_post::handle(store, ctx, body).await
        }
        Method::POST => s3_error(
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
            "This bucket operation is not implemented",
            &ctx.resource(),
        ),
        _ => s3_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "MethodNotAllowed",
            "The specified method is not allowed",
            &ctx.bucket,
        ),
    }
}

async fn get_bucket_cors_s3(store: LocalObjectStore, ctx: handlers::BucketCtx) -> Response {
    match store.bucket_meta(&ctx.bucket).await {
        Ok(meta) if meta.cors.is_empty() => s3_error(
            StatusCode::NOT_FOUND,
            "NoSuchCORSConfiguration",
            "The CORS configuration does not exist",
            &ctx.resource(),
        ),
        Ok(meta) => {
            let rules = meta.cors.iter().map(|rule| {
                let origins = rule.allowed_origins.iter().map(|v| format!("<AllowedOrigin>{}</AllowedOrigin>", xml::escape_xml(v))).collect::<String>();
                let methods = rule.allowed_methods.iter().map(|v| format!("<AllowedMethod>{}</AllowedMethod>", xml::escape_xml(v))).collect::<String>();
                let headers = rule.allowed_headers.iter().map(|v| format!("<AllowedHeader>{}</AllowedHeader>", xml::escape_xml(v))).collect::<String>();
                let expose = rule.expose_headers.iter().map(|v| format!("<ExposeHeader>{}</ExposeHeader>", xml::escape_xml(v))).collect::<String>();
                let max_age = rule.max_age_seconds.map(|v| format!("<MaxAgeSeconds>{v}</MaxAgeSeconds>")).unwrap_or_default();
                format!("<CORSRule>{origins}{methods}{headers}{expose}{max_age}</CORSRule>")
            }).collect::<String>();
            xml_response(StatusCode::OK, format!(r#"<?xml version="1.0" encoding="UTF-8"?><CORSConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">{rules}</CORSConfiguration>"#))
        }
        Err(err) => storage_error_response(err, &ctx.resource()),
    }
}

fn cors_xml_values(xml: &str, tag: &str) -> Vec<String> {
    let pattern = format!(r#"(?s)<{tag}>\s*(.*?)\s*</{tag}>"#);
    Regex::new(&pattern)
        .unwrap()
        .captures_iter(xml)
        .filter_map(|capture| capture.get(1).map(|value| unescape_xml(value.as_str())))
        .collect()
}

async fn put_bucket_cors_s3(
    store: LocalObjectStore,
    ctx: handlers::BucketCtx,
    body: Body,
) -> Response {
    let bytes = match axum::body::to_bytes(body, 256 * 1024).await {
        Ok(bytes) => bytes,
        Err(_) => return s3_error(StatusCode::BAD_REQUEST, "MalformedXML", "Invalid CORS document", &ctx.resource()),
    };
    let xml_body = String::from_utf8_lossy(&bytes);
    let rule_re = Regex::new(r#"(?s)<CORSRule>(.*?)</CORSRule>"#).unwrap();
    let mut rules = Vec::new();
    for capture in rule_re.captures_iter(&xml_body) {
        let body = capture.get(1).map(|value| value.as_str()).unwrap_or("");
        let origins = cors_xml_values(body, "AllowedOrigin");
        let methods = cors_xml_values(body, "AllowedMethod");
        let valid_methods = methods.iter().all(|method| {
            matches!(
                method.to_ascii_uppercase().as_str(),
                "GET" | "PUT" | "POST" | "DELETE" | "HEAD"
            )
        });
        let valid_patterns = origins
            .iter()
            .chain(cors_xml_values(body, "AllowedHeader").iter())
            .all(|value| value.matches('*').count() <= 1);
        if origins.is_empty() || methods.is_empty() || !valid_methods || !valid_patterns {
            return s3_error(StatusCode::BAD_REQUEST, "InvalidRequest", "Invalid CORS rule", &ctx.resource());
        }
        let allowed_headers = cors_xml_values(body, "AllowedHeader");
        rules.push(crate::storage::metadata::CorsRule {
            allowed_origins: origins,
            allowed_methods: methods,
            allowed_headers,
            expose_headers: cors_xml_values(body, "ExposeHeader"),
            max_age_seconds: cors_xml_values(body, "MaxAgeSeconds").first().and_then(|value| value.parse().ok()),
        });
    }
    if rules.is_empty() || rules.len() > 100 {
        return s3_error(StatusCode::BAD_REQUEST, "MalformedXML", "CORSConfiguration must contain 1 to 100 rules", &ctx.resource());
    }
    let (stamp, origin) = match settings_stamp(&ctx.query) {
        Ok(stamp) => (stamp.clone(), stamp.map(crate::storage::store::WriteOrigin::Replicated).unwrap_or_default()),
        Err(message) => return s3_error(StatusCode::BAD_REQUEST, "InvalidArgument", message, &ctx.resource()),
    };
    match store.apply_bucket_cors(&ctx.bucket, rules, stamp, &origin).await {
        Ok(_) => empty_response(StatusCode::OK),
        Err(err) => storage_error_response(err, &ctx.resource()),
    }
}

async fn changelog_s3(store: LocalObjectStore, ctx: handlers::BucketCtx) -> Response {
    use axum::response::IntoResponse;
    // A replication link names itself: the console lists who replicates
    // this bucket, and a merge link here pairing the bucket with the
    // reader's site is reported back (one merge link per pair suffices).
    let merge_back = ctx
        .headers
        .get(replication::peer::HEADER_REPLICATOR)
        .and_then(|v| v.to_str().ok())
        .and_then(|replicator| store.replica_read(&ctx.bucket, replicator, true));
    let mut response = if ctx.query.contains_key(notify::read::QUERY_SNAPSHOT) {
        let result = match notify::read::snapshot_params(&ctx.query) {
            Ok(params) => notify::read::snapshot(&store, &ctx.bucket, &params).await,
            Err(err) => Err(err),
        };
        match result {
            Ok(page) => axum::Json(page).into_response(),
            Err(err) => err.into_response(),
        }
    } else {
        let result = match notify::read::read_params(&ctx.query) {
            Ok(params) => notify::read::read(&store, &ctx.bucket, &params).await,
            Err(err) => Err(err),
        };
        match result {
            Ok(page) => axum::Json(page).into_response(),
            Err(err) => err.into_response(),
        }
    };
    if let Some(value) = merge_back.and_then(|m| HeaderValue::from_str(&m).ok()) {
        response.headers_mut().insert(replication::peer::HEADER_MERGE_BACK, value);
    }
    response
}

/// rusts3 extension: what the caller may do on this bucket — the check a
/// replication link runs against its peer before it is created.
async fn access_s3(store: LocalObjectStore, ctx: handlers::BucketCtx) -> Response {
    use axum::response::IntoResponse;
    use replication::peer::{AccessReport, READ_ACTIONS, WRITE_ACTIONS};
    let meta = match store.bucket_meta(&ctx.bucket).await {
        Ok(meta) => meta,
        Err(err) => return storage_error_response(err, &ctx.resource()),
    };
    let allowed = |action: &'static str| match &ctx.identity {
        // Auth disabled: everything is allowed.
        None => true,
        Some(identity) => replication::allowed_to_peer(identity, action, &ctx.bucket),
    };
    let actions = READ_ACTIONS
        .iter()
        .chain(WRITE_ACTIONS.iter())
        .map(|action| (action.to_string(), allowed(action)))
        .collect();
    let merge_back = ctx
        .headers
        .get(replication::peer::HEADER_REPLICATOR)
        .and_then(|v| v.to_str().ok())
        .and_then(|replicator| store.replica_read(&ctx.bucket, replicator, false));
    axum::Json(AccessReport {
        site_id: store.site_id(),
        site_name: store.site_name(),
        bucket: ctx.bucket.clone(),
        read_only: meta.read_only,
        actions,
        merge_back,
        versioning: meta.versioning.as_str().to_string(),
    })
    .into_response()
}

async fn delete_bucket_cors_s3(store: LocalObjectStore, ctx: handlers::BucketCtx) -> Response {
    match store.set_bucket_cors(&ctx.bucket, Vec::new()).await {
        Ok(()) => empty_response(StatusCode::NO_CONTENT),
        Err(err) => storage_error_response(err, &ctx.resource()),
    }
}

async fn object_route(
    State(store): State<LocalObjectStore>,
    Path((bucket, key)): Path<(String, String)>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
    method: Method,
    request_id: Option<Extension<RequestId>>,
    identity: Option<Extension<Identity>>,
    body: Body,
) -> Response {
    let query = parse_s3_query(raw_query.as_deref().unwrap_or(""));
    let ctx = handlers::ObjectCtx {
        request_id: request_id.map(|Extension(id)| id.0).unwrap_or_default(),
        identity: identity.map(|Extension(id)| id),
        bucket,
        key,
        query,
        headers,
        method: method.clone(),
    };
    log::debug!(
        "[{}] handler object method={} {}",
        ctx.request_id,
        ctx.method,
        ctx.resource()
    );
    // A legal-hold or retention request must never read, overwrite, or delete
    // the object itself.
    if ctx.query.contains_key("legal-hold") || ctx.query.contains_key("retention") {
        return s3_error(
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
            "Object Lock is not supported",
            &ctx.resource(),
        );
    }
    // Resolve the verb once, then hand the whole context to exactly one
    // self-contained handler module.
    let has_upload_id = ctx.query.contains_key("uploadId");
    let has_part_number = ctx.query.contains_key("partNumber");
    let has_uploads = ctx.query.contains_key("uploads");
    let is_copy = ctx.headers.contains_key("x-amz-copy-source");
    match method {
        Method::PUT if has_upload_id && has_part_number && is_copy => {
            handlers::copy_part::handle(store, ctx, body).await
        }
        Method::PUT if has_upload_id && has_part_number => {
            handlers::put_part::handle(store, ctx, body).await
        }
        // `partNumber` is only meaningful with an `uploadId`; without one this is
        // a malformed request, not a plain object PUT (which would silently
        // store the body under the key and drop the caller's part intent).
        Method::PUT if has_part_number => s3_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "partNumber requires an uploadId",
            &ctx.resource(),
        ),
        // Object tagging, on the current version or the one `versionId`
        // names.
        Method::GET | Method::PUT | Method::DELETE if ctx.query.contains_key("tagging") => {
            handlers::object_tagging::handle(store, ctx, body).await
        }
        Method::PUT if is_copy => handlers::copy_object::handle(store, ctx, body).await,
        Method::PUT => handlers::put_object::handle(store, ctx, body).await,
        Method::GET if has_upload_id => handlers::list_parts::handle(store, ctx, body).await,
        // `?attributes` is metadata-only and GET-exclusive in AWS; a HEAD
        // carrying it falls through to the ordinary object read, which is what
        // a HEAD asks for anyway.
        Method::GET if ctx.query.contains_key("attributes") => {
            handlers::get_object_attributes::handle(store, ctx, body).await
        }
        Method::GET | Method::HEAD => handlers::get_object::handle(store, ctx, body).await,
        Method::DELETE if has_upload_id => {
            handlers::abort_multipart::handle(store, ctx, body).await
        }
        Method::DELETE => handlers::delete_object::handle(store, ctx, body).await,
        Method::POST if has_uploads => handlers::create_multipart::handle(store, ctx, body).await,
        Method::POST if has_upload_id => {
            handlers::complete_multipart::handle(store, ctx, body).await
        }
        Method::POST if handlers::browser_post::is_form(&ctx.headers) => s3_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "MethodNotAllowed",
            "The specified method is not allowed against this resource",
            &ctx.resource(),
        ),
        Method::POST => s3_error(
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
            "This object operation is not implemented",
            &ctx.resource(),
        ),
        _ => s3_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "MethodNotAllowed",
            "The specified method is not allowed",
            &ctx.resource(),
        ),
    }
}

fn parse_complete_parts_xml(xml: &str) -> Result<Vec<CompletePartRequest>, &'static str> {
    let part_re = Regex::new(r#"(?s)<Part>\s*(.*?)\s*</Part>"#).unwrap();
    let number_re = Regex::new(r#"(?s)<PartNumber>\s*(\d+)\s*</PartNumber>"#).unwrap();
    let etag_re = Regex::new(r#"(?s)<ETag>\s*"?([^"<]+)"?\s*</ETag>"#).unwrap();
    let mut parts = Vec::new();
    for capture in part_re.captures_iter(xml) {
        let block = capture.get(1).ok_or("Invalid Part")?.as_str();
        let number = number_re
            .captures(block)
            .and_then(|v| v.get(1))
            .and_then(|v| v.as_str().parse::<u16>().ok())
            .ok_or("Invalid PartNumber")?;
        let etag = normalize_complete_etag(
            etag_re
                .captures(block)
                .and_then(|v| v.get(1))
                .ok_or("Invalid ETag")?
                .as_str(),
        );
        parts.push(CompletePartRequest { number, etag });
    }
    if parts.is_empty() {
        let flat_number_re = Regex::new(r#"(?s)<PartNumber>\s*(\d+)\s*</PartNumber>"#).unwrap();
        let flat_etag_re = Regex::new(r#"(?s)<ETag>\s*"?([^"<]+)"?\s*</ETag>"#).unwrap();
        let numbers = flat_number_re
            .captures_iter(xml)
            .filter_map(|capture| capture.get(1).and_then(|v| v.as_str().parse::<u16>().ok()))
            .collect::<Vec<_>>();
        let etags = flat_etag_re
            .captures_iter(xml)
            .filter_map(|capture| capture.get(1).map(|v| normalize_complete_etag(v.as_str())))
            .collect::<Vec<_>>();
        if numbers.len() == etags.len() && !numbers.is_empty() {
            parts = numbers
                .into_iter()
                .zip(etags)
                .map(|(number, etag)| CompletePartRequest { number, etag })
                .collect();
        }
    }
    if parts.is_empty() {
        Err("No multipart parts found")
    } else {
        Ok(parts)
    }
}

/// S3's ceiling on keys in one DeleteObjects request.
const MAX_DELETE_OBJECTS_KEYS: usize = 1000;

/// Parses a DeleteObjects body into its keys and the Quiet flag.
///
/// Parsed as real XML rather than pattern-matched: a key's text is kept
/// byte-for-byte (`"report "` must not become `"report"`), entities --
/// named, decimal and hex -- are decoded exactly once, and CDATA is honoured.
/// The error is the message of a `MalformedXML` reply.
fn parse_delete_objects_xml(xml: &str) -> Result<(Vec<(String, Option<String>)>, bool), &'static str> {
    let root = parse_xml_tree(xml)?;
    if root.name != "Delete" {
        return Err("The XML you provided was not well-formed or did not validate against our published schema");
    }
    let quiet = root
        .children
        .iter()
        .find(|child| child.name == "Quiet")
        .map(|quiet| quiet.text.trim().eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let mut keys = Vec::new();
    for object in root.children.iter().filter(|child| child.name == "Object") {
        let key = object
            .children
            .iter()
            .find(|child| child.name == "Key")
            .ok_or("The XML you provided was not well-formed or did not validate against our published schema")?;
        let version_id = object
            .children
            .iter()
            .find(|child| child.name == "VersionId")
            .map(|v| v.text.trim().to_string())
            .filter(|v| !v.is_empty());
        keys.push((key.text.clone(), version_id));
        if keys.len() > MAX_DELETE_OBJECTS_KEYS {
            return Err("The XML you provided was not well-formed or did not validate against our published schema");
        }
    }
    if keys.is_empty() {
        return Err("No Object keys found in Delete request");
    }
    Ok((keys, quiet))
}

/// One element of a parsed request body: its local name (namespace prefix
/// dropped), its child elements, and its decoded character data (text and
/// CDATA concatenated, whitespace preserved).
#[derive(Debug, Default)]
struct XmlNode {
    name: String,
    children: Vec<XmlNode>,
    text: String,
}

/// A deliberately small, non-validating XML parser for S3 request bodies.
/// Handles the XML declaration, processing instructions, comments, CDATA,
/// attributes (skipped, quote-aware), self-closing tags and entity decoding.
/// DTDs are refused outright, so no user-defined entity can ever expand.
fn parse_xml_tree(xml: &str) -> Result<XmlNode, &'static str> {
    const MALFORMED: &str =
        "The XML you provided was not well-formed or did not validate against our published schema";
    fn local_name(raw: &str) -> String {
        raw.rsplit(':').next().unwrap_or(raw).to_string()
    }
    let mut stack: Vec<XmlNode> = Vec::new();
    let mut root: Option<XmlNode> = None;
    let mut rest = xml.strip_prefix('\u{feff}').unwrap_or(xml);
    loop {
        let lt = rest.find('<').unwrap_or(rest.len());
        let text = &rest[..lt];
        match stack.last_mut() {
            Some(top) => top.text.push_str(&unescape_xml(text)),
            None if !text.trim().is_empty() => return Err(MALFORMED),
            None => {}
        }
        rest = &rest[lt..];
        if rest.is_empty() {
            break;
        }
        if let Some(after) = rest.strip_prefix("<?") {
            let end = after.find("?>").ok_or(MALFORMED)?;
            rest = &after[end + 2..];
        } else if let Some(after) = rest.strip_prefix("<!--") {
            let end = after.find("-->").ok_or(MALFORMED)?;
            rest = &after[end + 3..];
        } else if let Some(after) = rest.strip_prefix("<![CDATA[") {
            let end = after.find("]]>").ok_or(MALFORMED)?;
            stack.last_mut().ok_or(MALFORMED)?.text.push_str(&after[..end]);
            rest = &after[end + 3..];
        } else if rest.starts_with("<!") {
            return Err(MALFORMED);
        } else if let Some(after) = rest.strip_prefix("</") {
            let end = after.find('>').ok_or(MALFORMED)?;
            let name = local_name(after[..end].trim());
            let node = stack.pop().ok_or(MALFORMED)?;
            if node.name != name {
                return Err(MALFORMED);
            }
            match stack.last_mut() {
                Some(parent) => parent.children.push(node),
                None if root.is_none() => root = Some(node),
                None => return Err(MALFORMED),
            }
            rest = &after[end + 1..];
        } else {
            let after = &rest[1..];
            let mut quote = None;
            let end = after
                .char_indices()
                .find(|&(_, ch)| match quote {
                    Some(q) if ch == q => {
                        quote = None;
                        false
                    }
                    Some(_) => false,
                    None if ch == '"' || ch == '\'' => {
                        quote = Some(ch);
                        false
                    }
                    None => ch == '>',
                })
                .map(|(i, _)| i)
                .ok_or(MALFORMED)?;
            let inner = &after[..end];
            let self_closing = inner.ends_with('/');
            let inner = inner.strip_suffix('/').unwrap_or(inner);
            let raw_name = inner.split(|c: char| c.is_whitespace()).next().unwrap_or("");
            if raw_name.is_empty() || (stack.is_empty() && root.is_some()) {
                return Err(MALFORMED);
            }
            let node = XmlNode {
                name: local_name(raw_name),
                ..XmlNode::default()
            };
            if self_closing {
                match stack.last_mut() {
                    Some(parent) => parent.children.push(node),
                    None => root = Some(node),
                }
            } else {
                stack.push(node);
            }
            rest = &after[end + 1..];
        }
    }
    if !stack.is_empty() {
        return Err(MALFORMED);
    }
    root.ok_or(MALFORMED)
}

/// Decodes XML character data exactly once: the five predefined entities plus
/// decimal (`&#10;`) and hex (`&#x1F600;`) character references. Anything that
/// is not a recognisable reference is kept literally.
pub(crate) fn unescape_xml(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut rest = value;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        let tail = &rest[amp..];
        let decoded = tail.find(';').filter(|&semi| semi <= 12).and_then(|semi| {
            let entity = &tail[1..semi];
            let ch = match entity {
                "lt" => Some('<'),
                "gt" => Some('>'),
                "amp" => Some('&'),
                "quot" => Some('"'),
                "apos" => Some('\''),
                _ => {
                    let code = if let Some(hex) = entity
                        .strip_prefix("#x")
                        .or_else(|| entity.strip_prefix("#X"))
                    {
                        u32::from_str_radix(hex, 16).ok()
                    } else if let Some(dec) = entity.strip_prefix('#') {
                        dec.parse::<u32>().ok()
                    } else {
                        None
                    };
                    code.and_then(char::from_u32)
                }
            };
            ch.map(|ch| (ch, semi))
        });
        match decoded {
            Some((ch, semi)) => {
                out.push(ch);
                rest = &tail[semi + 1..];
            }
            None => {
                out.push('&');
                rest = &tail[1..];
            }
        }
    }
    out.push_str(rest);
    out
}

/// The `?versionId=` of an `x-amz-copy-source`, when it names one.
pub(crate) fn parse_copy_source_version(raw: &str) -> Option<String> {
    let query = raw.split_once('?')?.1;
    query
        .split('&')
        .find_map(|pair| pair.strip_prefix("versionId="))
        .map(|v| percent_decode(v))
        .filter(|v| !v.is_empty())
}

pub(crate) fn parse_copy_source(raw: &str) -> Option<(String, String)> {
    // An `x-amz-copy-source` may carry a `?versionId=…` suffix (see
    // `parse_copy_source_version`); it is not part of the key.
    let raw = raw.split('?').next().unwrap_or(raw);
    let path = percent_decode(raw.trim_start_matches('/'));
    let slash = path.find('/')?;
    let bucket = path[..slash].to_string();
    let key = path[slash + 1..].to_string();
    if bucket.is_empty() || key.is_empty() {
        return None;
    }
    Some((bucket, key))
}

fn parse_copy_source_range(headers: &HeaderMap) -> Result<Option<(u64, u64)>, &'static str> {
    let Some(value) = headers
        .get("x-amz-copy-source-range")
        .and_then(|v| v.to_str().ok())
    else {
        return Ok(None);
    };
    let Some(range) = value.strip_prefix("bytes=") else {
        return Err("Invalid x-amz-copy-source-range");
    };
    let Some((start, end)) = range.split_once('-') else {
        return Err("Invalid x-amz-copy-source-range");
    };
    let start = start
        .parse::<u64>()
        .map_err(|_| "Invalid x-amz-copy-source-range")?;
    let end = end
        .parse::<u64>()
        .map_err(|_| "Invalid x-amz-copy-source-range")?;
    if start > end {
        return Err("Invalid x-amz-copy-source-range");
    }
    Ok(Some((start, end)))
}

fn copy_source_preconditions_match(
    headers: &HeaderMap,
    source_etag: &str,
    source_last_modified_ms: i64,
) -> bool {
    if let Some(value) = headers
        .get("x-amz-copy-source-if-match")
        .and_then(|v| v.to_str().ok())
    {
        if !etag_condition_contains(value, source_etag) {
            return false;
        }
    }

    if let Some(value) = headers
        .get("x-amz-copy-source-if-none-match")
        .and_then(|v| v.to_str().ok())
    {
        if etag_condition_contains(value, source_etag) {
            return false;
        }
    }

    // S3 copies when if-match holds even if if-unmodified-since fails.
    if let Some(value) = headers
        .get("x-amz-copy-source-if-unmodified-since")
        .and_then(|v| v.to_str().ok())
        .filter(|_| !headers.contains_key("x-amz-copy-source-if-match"))
    {
        if let Some(since_ms) = parse_http_date_ms(value) {
            if source_last_modified_ms > since_ms {
                return false;
            }
        }
    }

    if let Some(value) = headers
        .get("x-amz-copy-source-if-modified-since")
        .and_then(|v| v.to_str().ok())
    {
        if let Some(since_ms) = parse_http_date_ms(value) {
            if source_last_modified_ms <= since_ms {
                return false;
            }
        }
    }

    true
}

fn etag_condition_contains(value: &str, etag: &str) -> bool {
    let etag = etag.trim().trim_matches('"');
    value.split(',').any(|candidate| {
        let candidate = candidate.trim().trim_matches('"');
        candidate == "*" || candidate == etag
    })
}

fn percent_decode(s: &str) -> String {
    let mut out = Vec::with_capacity(s.len());
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(b) = u8::from_str_radix(hex, 16) {
                    out.push(b);
                    i += 3;
                    continue;
                }
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(crate) fn parse_s3_query(raw: &str) -> HashMap<String, String> {
    raw.split('&')
        .filter(|part| !part.is_empty())
        .filter_map(|part| {
            let mut it = part.splitn(2, '=');
            let key = it.next()?;
            let value = it.next().unwrap_or("");
            Some((percent_decode(key), percent_decode(value)))
        })
        .collect()
}

fn normalize_complete_etag(value: &str) -> String {
    unescape_xml(value.trim()).trim_matches('"').to_string()
}

fn is_aws_chunked(headers: &HeaderMap) -> bool {
    headers
        .get("x-amz-decoded-content-length")
        .and_then(|v| v.to_str().ok())
        .is_some()
        || headers
            .get("content-encoding")
            .and_then(|v| v.to_str().ok())
            .map(|v| v.to_ascii_lowercase().contains("aws-chunked"))
            .unwrap_or(false)
}

fn object_content_encoding(headers: &HeaderMap) -> Option<String> {
    let value = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())?;
    let encodings = value
        .split(',')
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .filter(|v| !v.eq_ignore_ascii_case("aws-chunked"))
        .collect::<Vec<_>>();
    if encodings.is_empty() {
        None
    } else {
        Some(encodings.join(", "))
    }
}

fn storage_class_header(headers: &HeaderMap) -> Option<&str> {
    headers
        .get("x-amz-storage-class")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|v| !v.is_empty())
}

/// Returns an `InvalidStorageClass` error response when the client supplied a
/// storage class that is not one of the known S3 values; otherwise `None`.
fn reject_invalid_storage_class(value: Option<&str>, resource: &str) -> Option<Response> {
    if is_valid_storage_class(value) {
        None
    } else {
        Some(s3_error(
            StatusCode::BAD_REQUEST,
            "InvalidStorageClass",
            "The storage class you specified is not valid",
            resource,
        ))
    }
}

fn extract_user_meta(headers: &HeaderMap) -> Result<BTreeMap<String, String>, String> {
    let mut meta = BTreeMap::new();
    for (name, value) in headers {
        let Some(key) = name.as_str().strip_prefix("x-amz-meta-") else {
            continue;
        };
        if key.is_empty() {
            return Err("User metadata key must not be empty".to_string());
        }
        let value = value
            .to_str()
            .map_err(|_| "User metadata values must be valid UTF-8".to_string())?;
        meta.insert(key.to_ascii_lowercase(), value.to_string());
    }

    let total = meta
        .iter()
        .map(|(key, value)| key.as_bytes().len() + value.as_bytes().len())
        .sum::<usize>();
    if total > MAX_USER_META_BYTES {
        return Err(format!(
            "User metadata size exceeds {MAX_USER_META_BYTES} bytes"
        ));
    }
    Ok(meta)
}

fn expected_payload_sha256(headers: &HeaderMap, aws_chunked: bool) -> Option<String> {
    if aws_chunked {
        return None;
    }
    let value = headers
        .get("x-amz-content-sha256")
        .and_then(|v| v.to_str().ok())?;
    if value.eq_ignore_ascii_case("UNSIGNED-PAYLOAD") || value.starts_with("STREAMING-") {
        return None;
    }
    Some(value.to_ascii_lowercase())
}

fn known_unimplemented_bucket_query(query: &HashMap<String, String>) -> bool {
    [
        "cors",
        "website",
        "lifecycle",
        "object-lock",
        "policy",
        "acl",
        "tagging",
    ]
    .iter()
    .any(|k| query.contains_key(*k))
}

/// Bucket sub-resources this server does not implement, for the verbs whose
/// fall-through is destructive or dishonest (see the routing arm). Deliberately
/// broader than [`known_unimplemented_bucket_query`], which only guards GET —
/// answering a write with "200, applied" or with a bucket deletion is far worse
/// than a read returning an empty listing. `cors`, `versions`, `uploads`,
/// `location`, `delete` and `rebuildIndex` are implemented and absent here.
fn unimplemented_bucket_subresource(query: &HashMap<String, String>) -> bool {
    [
        "accelerate",
        "acl",
        "analytics",
        "encryption",
        "intelligent-tiering",
        "inventory",
        "lifecycle",
        "logging",
        "metrics",
        "notification",
        "object-lock",
        "ownershipControls",
        "policy",
        "publicAccessBlock",
        "replication",
        "requestPayment",
        "tagging",
        "website",
    ]
    .iter()
    .any(|k| query.contains_key(*k))
}

/// The `x-amz-tagging` request header of a write: the new object's tags.
/// `Ok(None)` when absent; a malformed value is the S3 message.
pub(crate) fn extract_tags(headers: &HeaderMap) -> Result<Option<BTreeMap<String, String>>, String> {
    match headers.get("x-amz-tagging") {
        None => Ok(None),
        Some(value) => {
            let value = value.to_str().map_err(|_| "The TagKey you have provided is invalid".to_string())?;
            crate::storage::metadata::parse_tagging_header(value).map(Some)
        }
    }
}

/// Adds `x-amz-version-id` to a write's response when the store reported
/// one (the bucket has versioning enabled or suspended).
pub(crate) fn with_version_id(mut response: Response, version_id: Option<&str>) -> Response {
    if let Some(value) = version_id.and_then(|v| axum::http::HeaderValue::from_str(v).ok()) {
        response.headers_mut().insert("x-amz-version-id", value);
    }
    response
}

/// `GET /{bucket}?versioning`: the bucket's versioning state. S3 omits
/// `Status` for a bucket that was never enabled.
async fn get_bucket_versioning_s3(store: LocalObjectStore, ctx: handlers::BucketCtx) -> Response {
    match store.bucket_versioning(&ctx.bucket).await {
        Ok(state) => {
            let status = match state {
                crate::storage::metadata::BucketVersioning::Off => String::new(),
                crate::storage::metadata::BucketVersioning::Enabled => "<Status>Enabled</Status>".to_string(),
                crate::storage::metadata::BucketVersioning::Suspended => "<Status>Suspended</Status>".to_string(),
            };
            xml_response(
                StatusCode::OK,
                format!(r#"<?xml version="1.0" encoding="UTF-8"?><VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">{status}</VersioningConfiguration>"#),
            )
        }
        Err(err) => storage_error_response(err, &ctx.resource()),
    }
}

/// `PUT /{bucket}?versioning`: enable or suspend versioning. Enabling needs
/// the bucket on the current storage layout (409 otherwise).
async fn put_bucket_versioning_s3(store: LocalObjectStore, ctx: handlers::BucketCtx, body: Body) -> Response {
    let bytes = match axum::body::to_bytes(body, 64 * 1024).await {
        Ok(bytes) => bytes,
        Err(_) => return s3_error(StatusCode::BAD_REQUEST, "MalformedXML", "Invalid versioning document", &ctx.resource()),
    };
    let xml_body = String::from_utf8_lossy(&bytes);
    let status = Regex::new(r#"(?s)<Status>\s*(.*?)\s*</Status>"#)
        .unwrap()
        .captures(&xml_body)
        .and_then(|c| c.get(1).map(|m| m.as_str().to_string()));
    let state = match status.as_deref() {
        Some("Enabled") => crate::storage::metadata::BucketVersioning::Enabled,
        Some("Suspended") => crate::storage::metadata::BucketVersioning::Suspended,
        _ => {
            return s3_error(
                StatusCode::BAD_REQUEST,
                "MalformedXML",
                "The versioning document must set Status to Enabled or Suspended",
                &ctx.resource(),
            )
        }
    };
    let (stamp, origin) = match settings_stamp(&ctx.query) {
        Ok(stamp) => (stamp.clone(), stamp.map(crate::storage::store::WriteOrigin::Replicated).unwrap_or_default()),
        Err(message) => return s3_error(StatusCode::BAD_REQUEST, "InvalidArgument", message, &ctx.resource()),
    };
    match store.apply_bucket_versioning(&ctx.bucket, state, stamp, &origin).await {
        Ok(_) => empty_response(StatusCode::OK),
        Err(StorageError::BucketInUse(message)) => s3_error(StatusCode::CONFLICT, "InvalidBucketState", message, &ctx.resource()),
        Err(err) => storage_error_response(err, &ctx.resource()),
    }
}

/// `x-rs3-author=` in a replicated write's query: the site where a client
/// made the change (only with a replicated origin; ignored otherwise).
pub(crate) fn replicated_author(query: &HashMap<String, String>, origin: &crate::storage::write::WriteOrigin) -> Option<String> {
    origin.given_stamp()?;
    query
        .get("x-rs3-author")
        .filter(|site| crate::storage::stamp::validate_site_id(site).is_ok())
        .cloned()
}

/// `x-rs3-stamp=` in a settings write's query: a peer's change, replicated.
fn settings_stamp(query: &HashMap<String, String>) -> Result<Option<crate::storage::stamp::Stamp>, String> {
    match query.get("x-rs3-stamp") {
        None => Ok(None),
        Some(value) => {
            let stamp = crate::storage::stamp::Stamp::parse_header(value)?;
            stamp_not_far_ahead(&stamp)?;
            Ok(Some(stamp))
        }
    }
}

/// A replicated write's stamp is observed by this site's clock, so a bad
/// peer clock cannot be allowed to drag it into the future: a stamp more
/// than [`MAX_FUTURE_MS`](crate::storage::stamp::MAX_FUTURE_MS) ahead is
/// refused, whichever way it arrived (header or query).
fn stamp_not_far_ahead(stamp: &crate::storage::stamp::Stamp) -> Result<(), String> {
    if stamp.ms > crate::storage::time::now_ms() + crate::storage::stamp::MAX_FUTURE_MS {
        return Err("x-rs3-stamp is too far in the future (check the source site's clock)".to_string());
    }
    Ok(())
}

fn storage_error_response(err: StorageError, resource: &str) -> Response {
    match err {
        StorageError::BucketNotFound(ref bucket) => s3_error_detailed(
            StatusCode::NOT_FOUND,
            "NoSuchBucket",
            "The specified bucket does not exist",
            resource,
            vec![("BucketName".to_string(), bucket.clone())],
        ),
        StorageError::ObjectNotFound { ref key, .. } => s3_error_detailed(
            StatusCode::NOT_FOUND,
            "NoSuchKey",
            // The trailing full stop is AWS's, verified on the wire; a client
            // matching on the message string sees a different message without
            // it.
            "The specified key does not exist.",
            resource,
            vec![("Key".to_string(), key.clone())],
        ),
        StorageError::NoSuchUpload(ref upload_id) => s3_error_detailed(
            StatusCode::NOT_FOUND,
            "NoSuchUpload",
            "The specified upload does not exist. The upload ID may be invalid, \
             or the upload may have been aborted or completed.",
            resource,
            vec![("UploadId".to_string(), upload_id.clone())],
        ),
        StorageError::InvalidBucketName(_)
        | StorageError::InvalidObjectKey(_)
        | StorageError::InvalidStagingId(_)
        | StorageError::InvalidMultipartUpload(_) => s3_error(
            StatusCode::BAD_REQUEST,
            "InvalidArgument",
            err.to_string(),
            resource,
        ),
        StorageError::EntityTooSmall(_) => s3_error(
            StatusCode::BAD_REQUEST,
            "EntityTooSmall",
            err.to_string(),
            resource,
        ),
        // Malformed aws-chunked framing or a failed chunk signature is the
        // client's fault.
        StorageError::InvalidAwsChunkedBody(ref message)
            if message.contains(crate::storage::aws_chunked::CHUNK_SIGNATURE_MISMATCH) =>
        {
            s3_error(
                StatusCode::FORBIDDEN,
                "SignatureDoesNotMatch",
                err.to_string(),
                resource,
            )
        }
        StorageError::InvalidAwsChunkedBody(_) => s3_error(
            StatusCode::BAD_REQUEST,
            "IncompleteBody",
            err.to_string(),
            resource,
        ),
        StorageError::PayloadHashMismatch { .. } => s3_error(
            StatusCode::BAD_REQUEST,
            "XAmzContentSHA256Mismatch",
            err.to_string(),
            resource,
        ),
        StorageError::CorruptObject(_) => s3_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            err.to_string(),
            resource,
        ),
        StorageError::BucketRebuilding(_) => {
            let mut response = s3_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "SlowDown",
                "Bucket index rebuild or storage layout upgrade in progress; retry shortly",
                resource,
            );
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("5"));
            response
        }
        StorageError::BucketReadOnly(_) => s3_error(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            err.to_string(),
            resource,
        ),
        StorageError::NoSuchVersion { .. } => s3_error(
            StatusCode::NOT_FOUND,
            "NoSuchVersion",
            "The specified version does not exist.".to_string(),
            resource,
        ),
        StorageError::VersionIsDeleteMarker { ref version_id, .. } => {
            let mut response = s3_error(
                StatusCode::METHOD_NOT_ALLOWED,
                "MethodNotAllowed",
                "The specified method is not allowed against this resource.".to_string(),
                resource,
            );
            response.headers_mut().insert("x-amz-delete-marker", axum::http::HeaderValue::from_static("true"));
            if let Ok(value) = axum::http::HeaderValue::from_str(version_id) {
                response.headers_mut().insert("x-amz-version-id", value);
            }
            response
        }
        StorageError::StaleStamp { ref current, .. } => {
            let mut response = s3_error(
                StatusCode::PRECONDITION_FAILED,
                "PreconditionFailed",
                err.to_string(),
                resource,
            );
            if let Ok(value) = HeaderValue::from_str(&current) {
                response.headers_mut().insert("x-rs3-stamp-current", value);
            }
            response
        }
        StorageError::BucketInUse(message) => s3_error(
            StatusCode::CONFLICT,
            "OperationAborted",
            message,
            resource,
        ),
        StorageError::PreconditionFailed { .. } => s3_error(
            StatusCode::PRECONDITION_FAILED,
            "PreconditionFailed",
            "At least one of the preconditions you specified did not hold",
            resource,
        ),
        _ => s3_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            err.to_string(),
            resource,
        ),
    }
}

/// The write model of an object request: who the write is from
/// ([`WriteOrigin`](crate::storage::write::WriteOrigin)), decided by its
/// `x-rs3-stamp` header (a replicated write keeps that stamp; it needs
/// `s3:ReplicateWrite`), and checked against a read-only bucket up front —
/// before any body is uploaded — so the refusal is cheap and the same for
/// PUT, copy, multipart completion and DELETE.
pub(crate) async fn write_options(
    store: &LocalObjectStore,
    ctx: &handlers::ObjectCtx,
    resource: &str,
) -> Result<crate::storage::store::WriteOptions, Response> {
    let stamp = replicated_stamp(ctx.identity.as_ref(), &ctx.headers, &ctx.bucket, &ctx.key, resource)?;
    // `x-rs3-versioned`: whether the replicated state is a real version on
    // its site (kept as such on a versioning-enabled bucket).
    let versioned = match ctx.headers.get("x-rs3-versioned").map(|v| v.to_str().unwrap_or("")) {
        None => None,
        Some(_) if stamp.is_none() => {
            return Err(s3_error(StatusCode::BAD_REQUEST, "InvalidArgument", "x-rs3-versioned needs x-rs3-stamp", resource))
        }
        Some("true") => Some(true),
        Some("false") => Some(false),
        Some(_) => return Err(s3_error(StatusCode::BAD_REQUEST, "InvalidArgument", "x-rs3-versioned must be true or false", resource)),
    };
    let options = crate::storage::store::WriteOptions::stamped(stamp).with_versioned(versioned);
    store
        .check_write_allowed(&ctx.bucket, &options.origin)
        .await
        .map_err(|err| storage_error_response(err, resource))?;
    Ok(options)
}

/// The `x-rs3-removed-stamp` header of a replicated DELETE: the stamp of
/// the version the delete removed, which it ranks by. Only with a stamped
/// (replicated) delete.
pub(crate) fn removed_stamp(
    headers: &HeaderMap,
    origin: &crate::storage::write::WriteOrigin,
) -> Result<Option<crate::storage::stamp::Stamp>, String> {
    match headers.get("x-rs3-removed-stamp").map(|v| v.to_str().map(crate::storage::stamp::Stamp::parse_header)) {
        None => Ok(None),
        Some(Ok(Ok(removed))) if origin.given_stamp().is_some() => Ok(Some(removed)),
        Some(_) => Err("x-rs3-removed-stamp must be <ms>.<counter>.<site> and needs x-rs3-stamp".to_string()),
    }
}

/// The `x-rs3-stamp` request header of a replicated write: the version
/// stamp the object keeps instead of a fresh local one. Setting it means
/// backdating (or forward-dating) the object, which decides last-writer-wins
/// conflicts, so it needs `s3:ReplicateWrite` on the object as well as the
/// write permission itself. `Ok(None)` when absent.
pub(crate) fn replicated_stamp(
    identity: Option<&Identity>,
    headers: &HeaderMap,
    bucket: &str,
    key: &str,
    resource: &str,
) -> Result<Option<crate::storage::stamp::Stamp>, Response> {
    let Some(value) = headers.get("x-rs3-stamp") else {
        return Ok(None);
    };
    let stamp = value
        .to_str()
        .map_err(|_| "x-rs3-stamp is not valid text".to_string())
        .and_then(crate::storage::stamp::Stamp::parse_header)
        .and_then(|stamp| stamp_not_far_ahead(&stamp).map(|()| stamp))
        .map_err(|message| s3_error(StatusCode::BAD_REQUEST, "InvalidArgument", message, resource))?;
    require_replicate_write(identity, bucket, key, resource, "x-rs3-stamp")?;
    Ok(Some(stamp))
}

/// `s3:ReplicateWrite` on the object, or `403` naming the header that
/// needs it.
fn require_replicate_write(
    identity: Option<&Identity>,
    bucket: &str,
    key: &str,
    resource: &str,
    header: &str,
) -> Result<(), Response> {
    if let Some(identity) = identity {
        let needed = [self::policy::Requirement::object("s3:ReplicateWrite", bucket, key)];
        if !identity.authorize(&needed) {
            return Err(s3_error(
                StatusCode::FORBIDDEN,
                "AccessDenied",
                format!("{header} requires s3:ReplicateWrite"),
                resource,
            ));
        }
    }
    Ok(())
}

/// The `x-rs3-replicate: true` header of a CreateMultipartUpload: the
/// upload is replication's (its completion carries the stamp the object
/// keeps), so a read-only bucket accepts it. Needs `s3:ReplicateWrite`
/// like a stamp does. A stamp is never sent here: no state exists yet for
/// it to name.
pub(crate) fn replicated_upload(
    identity: Option<&Identity>,
    headers: &HeaderMap,
    bucket: &str,
    key: &str,
    resource: &str,
) -> Result<bool, Response> {
    let Some(value) = headers.get(REPLICATE_HEADER) else {
        return Ok(false);
    };
    let value = value.to_str().unwrap_or("").trim();
    if !(value.eq_ignore_ascii_case("true") || value == "1") {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "InvalidArgument",
            format!("{REPLICATE_HEADER} must be true"),
            resource,
        ));
    }
    require_replicate_write(identity, bucket, key, resource, REPLICATE_HEADER)?;
    Ok(true)
}

/// Marks a CreateMultipartUpload as replication's (see [`replicated_upload`]).
pub(crate) const REPLICATE_HEADER: &str = "x-rs3-replicate";

fn s3_error(
    status: StatusCode,
    code: &str,
    message: impl Into<String>,
    resource: &str,
) -> Response {
    s3_error_detailed(status, code, message, resource, Vec::new())
}

/// [`s3_error`] plus the error-specific elements AWS attaches between
/// `<Message>` and `<Resource>` — e.g. `ArgumentName`/`ArgumentValue` on
/// `InvalidArgument`, `PartNumberRequested`/`ActualPartCount` on
/// `InvalidPartNumber`.
fn s3_error_detailed(
    status: StatusCode,
    code: &str,
    message: impl Into<String>,
    resource: &str,
    details: Vec<(String, String)>,
) -> Response {
    let message = message.into();
    // The resource no longer appears in the body -- real S3 names the
    // offending thing with a typed element instead -- so it is logged here,
    // where it is still the fastest way to see which key an error was about.
    log::debug!("s3 error {status} {code} on {resource}: {message}");
    let body = error_xml(&S3ErrorXml {
        code: code.to_string(),
        message,
        request_id: "rust-s3-server".to_string(),
        details,
    });
    xml_response(status, body)
}

fn xml_response(status: StatusCode, body: String) -> Response {
    let content_length = body.len();
    let mut response = (status, body).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/xml"),
    );
    response.headers_mut().insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&content_length.to_string()).unwrap(),
    );
    response.headers_mut().insert(
        "x-amz-request-id",
        HeaderValue::from_static("rust-s3-server"),
    );
    response
}

fn with_measure(mut response: Response, measure: OperationMeasure) -> Response {
    response.extensions_mut().insert(measure);
    response
}

fn empty_response(status: StatusCode) -> Response {
    let mut response = status.into_response();
    response
        .headers_mut()
        .insert(header::CONTENT_LENGTH, HeaderValue::from_static("0"));
    response.headers_mut().insert(
        "x-amz-request-id",
        HeaderValue::from_static("rust-s3-server"),
    );
    response
}

fn empty_response_with_etag(status: StatusCode, etag: &str) -> Response {
    let mut response = empty_response(status);
    response.headers_mut().insert(
        header::ETAG,
        HeaderValue::from_str(&quote_etag(etag)).unwrap(),
    );
    response
}

#[cfg(test)]
mod auth_regression_tests;
#[cfg(test)]
mod iam_e2e_tests;
#[cfg(test)]
mod integration_tests;
#[cfg(test)]
mod spec_tests;
#[cfg(test)]
mod tests;
