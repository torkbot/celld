// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Deployment-owned outbound HTTP capabilities.
//!
//! A restricted deployment gives JavaScript only named, origin-wide HTTP
//! bindings. The host retains the origin, audience, active Cell identity,
//! request identity, redirect policy, and the actual network send.

use crate::js::{self, HttpResponse};
use anyhow::{anyhow, bail, Context};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, HOST};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::Instant;
use url::Url;

pub const CONFIG_KEY: &str = "celld_egress";
pub const FEATURE: &str = crate::protocol::CELLD_EGRESS_FEATURE;
pub const CELL_HEADER: &str = "x-celld-cell";
pub const AUDIENCE_HEADER: &str = "x-celld-audience";
pub const REQUEST_ID_HEADER: &str = "x-celld-request-id";

const MAX_AUDIENCE_BYTES: usize = 256;

#[derive(Clone, Debug)]
pub enum DeploymentEgress {
    Ambient,
    Restricted(RestrictedEgress),
}

impl DeploymentEgress {
    pub fn is_restricted(&self) -> bool {
        matches!(self, Self::Restricted(_))
    }

    pub fn http_bindings(&self) -> &[OutboundHttpBinding] {
        match self {
            Self::Ambient => &[],
            Self::Restricted(egress) => &egress.http,
        }
    }
}

#[derive(Clone, Debug)]
pub struct RestrictedEgress {
    http: Vec<OutboundHttpBinding>,
}

#[derive(Clone, Debug)]
pub struct OutboundHttpBinding {
    binding: String,
    origin: Url,
    audience: String,
}

impl OutboundHttpBinding {
    pub fn binding(&self) -> &str {
        &self.binding
    }

    pub fn origin(&self) -> &Url {
        &self.origin
    }

    pub fn audience(&self) -> &str {
        &self.audience
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct EgressRecord {
    http: Vec<HttpRecord>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct HttpRecord {
    binding: String,
    origin: String,
    audience: String,
}

/// Validate operator configuration and return its canonical metadata form.
/// The returned value is what deployment identity and every startup consume.
pub fn normalize_config(value: &Value) -> anyhow::Result<Value> {
    let egress = parse_record(value).context("invalid celld_egress configuration")?;
    serde_json::to_value(EgressRecord {
        http: egress
            .http
            .into_iter()
            .map(|binding| HttpRecord {
                binding: binding.binding,
                origin: binding.origin.origin().ascii_serialization(),
                audience: binding.audience,
            })
            .collect(),
    })
    .context("encode normalized celld_egress configuration")
}

/// Parse and validate the normalized manifest contract at startup. Restricted
/// deployments are additionally checked against every other `env` binding so
/// JavaScript cannot receive an overwritten or ambiguous capability.
pub fn from_manifest(
    raw_metadata: &Value,
    required_features: &[String],
) -> anyhow::Result<DeploymentEgress> {
    crate::protocol::validate_required_features(required_features)?;
    let configured = raw_metadata.get(CONFIG_KEY);
    let marked = required_features.iter().any(|feature| feature == FEATURE);
    match (configured, marked) {
        (None, false) => Ok(DeploymentEgress::Ambient),
        (None, true) => bail!("deployment requires {FEATURE} but has no {CONFIG_KEY} metadata"),
        (Some(_), false) => bail!("deployment has {CONFIG_KEY} metadata without {FEATURE}"),
        (Some(value), true) => {
            let restricted = parse_record(value).context("invalid deployment celld_egress")?;
            validate_env_names(raw_metadata, &restricted)?;
            Ok(DeploymentEgress::Restricted(restricted))
        }
    }
}

fn parse_record(value: &Value) -> anyhow::Result<RestrictedEgress> {
    let record: EgressRecord =
        serde_json::from_value(value.clone()).context("decode exact egress fields")?;
    if record.http.is_empty() {
        bail!("celld_egress.http must contain at least one binding");
    }
    let mut names = BTreeSet::new();
    let mut origins = BTreeSet::new();
    let mut audiences = BTreeSet::new();
    let mut http = Vec::with_capacity(record.http.len());
    for (index, record) in record.http.into_iter().enumerate() {
        if !valid_binding_name(&record.binding) {
            bail!(
                "celld_egress.http[{index}] has invalid binding name {:?}",
                record.binding
            );
        }
        if !names.insert(record.binding.clone()) {
            bail!("duplicate celld egress binding {:?}", record.binding);
        }
        validate_audience(&record.audience)
            .with_context(|| format!("celld_egress.http[{index}] has invalid audience"))?;
        if !audiences.insert(record.audience.clone()) {
            bail!("duplicate celld egress audience {:?}", record.audience);
        }
        let origin = canonical_origin(&record.origin)
            .with_context(|| format!("celld_egress.http[{index}] has invalid origin"))?;
        let canonical = origin.origin().ascii_serialization();
        if !origins.insert(canonical.clone()) {
            bail!("duplicate celld egress origin {canonical:?}");
        }
        http.push(OutboundHttpBinding {
            binding: record.binding,
            origin,
            audience: record.audience,
        });
    }
    Ok(RestrictedEgress { http })
}

fn validate_env_names(raw_metadata: &Value, egress: &RestrictedEgress) -> anyhow::Result<()> {
    let mut names = BTreeMap::<&str, &str>::new();
    let bindings = raw_metadata
        .get("bindings")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("restricted deployment metadata has no bindings array"))?;
    for (index, binding) in bindings.iter().enumerate() {
        let object = binding
            .as_object()
            .ok_or_else(|| anyhow!("deployment binding {index} is not an object"))?;
        let name = object
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("deployment binding {index} has no string name"))?;
        let kind = object
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("deployment binding {name:?} has no string type"))?;
        if let Some(previous) = names.insert(name, kind) {
            bail!("deployment env binding {name:?} is duplicated by {previous:?} and {kind:?}");
        }
    }
    for binding in &egress.http {
        if let Some(kind) = names.get(binding.binding.as_str()) {
            bail!(
                "celld egress binding {:?} collides with deployment binding type {kind:?}",
                binding.binding
            );
        }
    }
    Ok(())
}

fn valid_binding_name(binding: &str) -> bool {
    binding.len() <= 128
        && binding
            .chars()
            .next()
            .is_some_and(|value| value == '_' || value == '$' || value.is_ascii_alphabetic())
        && binding
            .chars()
            .skip(1)
            .all(|value| value == '_' || value == '$' || value.is_ascii_alphanumeric())
}

fn validate_audience(audience: &str) -> anyhow::Result<()> {
    if audience.is_empty() || audience.len() > MAX_AUDIENCE_BYTES {
        bail!("audience must contain 1 to {MAX_AUDIENCE_BYTES} bytes");
    }
    if !audience
        .bytes()
        .all(|byte| (0x21..=0x7e).contains(&byte) && byte != b',')
    {
        bail!("audience must be one visible ASCII HTTP value without whitespace or commas");
    }
    HeaderValue::from_str(audience).context("audience is not one HTTP header value")?;
    Ok(())
}

fn canonical_origin(value: &str) -> anyhow::Result<Url> {
    let parsed = Url::parse(value).context("origin must be an absolute URL")?;
    if !matches!(parsed.scheme(), "http" | "https") {
        bail!("origin scheme must be http or https");
    }
    if parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.path() != "/"
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        bail!("origin must contain only scheme, host, and optional port");
    }
    Url::parse(&parsed.origin().ascii_serialization()).context("canonicalize origin")
}

pub(crate) struct ActiveCellAuthority {
    pub scope: String,
    pub epoch: u64,
    pub name: String,
}

/// A one-event host lease. Revocation and request handoff serialize on the
/// same mutex: either the event ends first and issuance fails, or reqwest takes
/// the already-built one-shot request first and later revocation is not
/// retroactive.
pub(crate) struct ActiveEventLease {
    active: Mutex<bool>,
}

impl ActiveEventLease {
    pub(crate) fn new() -> Self {
        Self {
            active: Mutex::new(true),
        }
    }

    pub(crate) fn revoke(&self) {
        *self.active.lock().expect("active event lease poisoned") = false;
    }

    fn hold(&self) -> anyhow::Result<MutexGuard<'_, bool>> {
        let lease = self
            .active
            .lock()
            .map_err(|_| anyhow!("active event lease poisoned"))?;
        if !*lease {
            bail!("bound HTTP caller stopped before request issuance");
        }
        Ok(lease)
    }
}

pub struct BoundHttpRequest {
    pub(crate) authority: ActiveCellAuthority,
    pub(crate) binding: OutboundHttpBinding,
    pub(crate) target: String,
    pub(crate) method: String,
    pub(crate) body: Vec<u8>,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) write_position: Option<u64>,
    pub(crate) event_lease: Arc<ActiveEventLease>,
}

pub struct BoundHttpCall {
    pub request: BoundHttpRequest,
    pub reply: tokio::sync::oneshot::Sender<anyhow::Result<HttpResponse>>,
}

impl BoundHttpRequest {
    /// Build the final request after its durability gate without issuing it.
    /// The runtime must still hold both event and residency authority while it
    /// calls `PreparedBoundHttpRequest::handoff`.
    pub(crate) fn prepare(self) -> anyhow::Result<PreparedBoundHttpRequest> {
        let url = resolve_target(self.binding.origin(), &self.target)?;
        let method = reqwest::Method::from_bytes(self.method.as_bytes())
            .context("invalid bound HTTP method")?;
        let request_id = js::request_id_string(js::next_request_id());
        let headers = authoritative_headers(
            self.headers,
            &self.authority.name,
            self.binding.audience(),
            &request_id,
        )?;
        let started = Instant::now();
        let request = bound_client()
            .request(method, url)
            .headers(headers)
            .body(self.body)
            .timeout(bound_timeout())
            .build()
            .context("build bound HTTP request")?;
        Ok(PreparedBoundHttpRequest {
            event_lease: self.event_lease,
            request,
            binding: self.binding.binding,
            cell: self.authority.name,
            request_id,
            started,
        })
    }
}

pub(crate) struct PreparedBoundHttpRequest {
    event_lease: Arc<ActiveEventLease>,
    request: reqwest::Request,
    binding: String,
    cell: String,
    request_id: String,
    started: Instant,
}

type BoundResponseFuture =
    Pin<Box<dyn Future<Output = Result<reqwest::Response, reqwest::Error>> + Send + 'static>>;

pub(crate) struct IssuedBoundHttpRequest {
    response: BoundResponseFuture,
    binding: String,
    cell: String,
    request_id: String,
    started: Instant,
}

impl PreparedBoundHttpRequest {
    /// Hand the final request to reqwest while the caller holds the exact
    /// residency registry guard. The event lease uses the same linearization:
    /// revocation either wins first or becomes a non-retroactive later event.
    pub(crate) fn handoff(self) -> anyhow::Result<IssuedBoundHttpRequest> {
        let event_lease = self.event_lease.hold()?;
        let response = Box::pin(bound_client().execute(self.request));
        drop(event_lease);
        Ok(IssuedBoundHttpRequest {
            response,
            binding: self.binding,
            cell: self.cell,
            request_id: self.request_id,
            started: self.started,
        })
    }
}

impl IssuedBoundHttpRequest {
    pub(crate) async fn resolve(self) -> anyhow::Result<HttpResponse> {
        let response = self.response.await.context("bound HTTP send")?;
        let status = response.status().as_u16();
        let headers = response
            .headers()
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_string(),
                    value.to_str().unwrap_or_default().to_string(),
                )
            })
            .collect();
        tracing::debug!(
            target: "timing",
            event = "bound_http_egress_timing",
            outcome = "issued",
            binding = self.binding,
            cell = self.cell,
            request_id = self.request_id,
            status,
            total_us = self.started.elapsed().as_micros() as u64,
            "bound HTTP request resolved"
        );
        Ok(HttpResponse {
            status,
            body: Vec::new(),
            stream: Some(js::reqwest_response_stream(response)),
            headers,
            ws: None,
            write_position: None,
        })
    }
}

fn bound_timeout() -> std::time::Duration {
    let seconds = std::env::var("CELLD_FETCH_TIMEOUT_S")
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|seconds| *seconds > 0)
        .unwrap_or(120);
    std::time::Duration::from_secs(seconds)
}

fn resolve_target(origin: &Url, target: &str) -> anyhow::Result<Url> {
    if !target.starts_with('/')
        || target.starts_with("//")
        || target.contains(['\\', '#', '\r', '\n'])
    {
        bail!("bound HTTP target must be one origin-relative path and query");
    }
    let resolved = origin.join(target).context("resolve bound HTTP target")?;
    if resolved.origin() != origin.origin()
        || !resolved.username().is_empty()
        || resolved.password().is_some()
        || resolved.fragment().is_some()
    {
        bail!("bound HTTP target cannot replace its configured origin");
    }
    Ok(resolved)
}

fn authoritative_headers(
    supplied: Vec<(String, String)>,
    cell: &str,
    audience: &str,
    request_id: &str,
) -> anyhow::Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    for (name, value) in supplied {
        if is_reserved_header(&name) || name.eq_ignore_ascii_case(HOST.as_str()) {
            continue;
        }
        let name =
            HeaderName::from_bytes(name.as_bytes()).context("invalid request header name")?;
        let value = HeaderValue::from_str(&value).context("invalid request header value")?;
        headers.append(name, value);
    }
    headers.insert(CELL_HEADER, HeaderValue::from_str(cell)?);
    headers.insert(AUDIENCE_HEADER, HeaderValue::from_str(audience)?);
    headers.insert(REQUEST_ID_HEADER, HeaderValue::from_str(request_id)?);
    Ok(headers)
}

fn is_reserved_header(name: &str) -> bool {
    [CELL_HEADER, AUDIENCE_HEADER, REQUEST_ID_HEADER]
        .iter()
        .any(|reserved| name.eq_ignore_ascii_case(reserved))
}

fn bound_client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .no_proxy()
            .retry(reqwest::retry::never())
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("build fixed bound HTTP client")
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn manifest(http: Value) -> Value {
        json!({
            "bindings": [],
            CONFIG_KEY: { "http": http },
        })
    }

    fn binding(name: &str, origin: &str, audience: &str) -> Value {
        json!({ "binding": name, "origin": origin, "audience": audience })
    }

    #[test]
    fn canonicalizes_and_requires_one_to_one_authorities() {
        let normalized = normalize_config(&json!({
            "http": [binding("CONTROL", "HTTPS://Example.COM:443", "control-v1")],
        }))
        .unwrap();
        assert_eq!(
            normalized["http"][0]["origin"],
            Value::String("https://example.com".into())
        );

        for duplicate in [
            vec![
                binding("CONTROL", "https://one.example", "one"),
                binding("CONTROL", "https://two.example", "two"),
            ],
            vec![
                binding("ONE", "https://example.com", "one"),
                binding("TWO", "https://EXAMPLE.com:443", "two"),
            ],
            vec![
                binding("ONE", "https://one.example", "same"),
                binding("TWO", "https://two.example", "same"),
            ],
        ] {
            assert!(normalize_config(&json!({ "http": duplicate })).is_err());
        }
    }

    #[test]
    fn rejects_malformed_configuration_and_startup_collisions() {
        for origin in [
            "example.com",
            "ftp://example.com",
            "https://user@example.com",
            "https://example.com/path",
            "https://example.com/?query",
            "https://example.com/#fragment",
        ] {
            assert!(
                normalize_config(&json!({
                    "http": [binding("CONTROL", origin, "control-v1")],
                }))
                .is_err(),
                "accepted origin {origin}"
            );
        }
        for audience in ["", "has space", "two,values", "line\nbreak", "café"] {
            assert!(
                normalize_config(&json!({
                    "http": [binding("CONTROL", "https://example.com", audience)],
                }))
                .is_err(),
                "accepted audience {audience:?}"
            );
        }
        assert!(normalize_config(&json!({
            "http": [binding(
                "CONTROL",
                "https://example.com",
                &"a".repeat(MAX_AUDIENCE_BYTES + 1),
            )],
        }))
        .is_err());
        for invalid in [
            json!({ "http": [] }),
            json!({ "http": [binding("not-valid", "https://example.com", "a")] }),
            json!({
                "http": [binding("CONTROL", "https://example.com", "a")],
                "optional_future": true,
            }),
            json!({
                "http": [{
                    "binding": "CONTROL",
                    "origin": "https://example.com",
                    "audience": "a",
                    "headers": { CELL_HEADER: "configured-spoof" },
                }],
            }),
        ] {
            assert!(normalize_config(&invalid).is_err());
        }

        let configured = manifest(json!([binding(
            "CONTROL",
            "https://example.com",
            "control-v1"
        )]));
        assert!(from_manifest(&configured, &[]).is_err());
        assert!(from_manifest(&json!({ "bindings": [] }), &[FEATURE.into()]).is_err());
        assert!(from_manifest(&configured, &[FEATURE.into(), FEATURE.into()]).is_err());
        assert!(from_manifest(&configured, &["unknown-v1".into()]).is_err());

        let collision = json!({
            "bindings": [{ "type": "plain_text", "name": "CONTROL" }],
            CONFIG_KEY: {
                "http": [binding("CONTROL", "https://example.com", "control-v1")],
            },
        });
        assert!(from_manifest(&collision, &[FEATURE.into()]).is_err());
        let duplicate_env = json!({
            "bindings": [
                { "type": "plain_text", "name": "VALUE" },
                { "type": "service", "name": "VALUE" },
            ],
            CONFIG_KEY: {
                "http": [binding("CONTROL", "https://example.com", "control-v1")],
            },
        });
        assert!(from_manifest(&duplicate_env, &[FEATURE.into()]).is_err());
    }

    #[test]
    fn relative_targets_and_authoritative_headers_fail_closed() {
        let origin = Url::parse("https://example.com").unwrap();
        assert_eq!(
            resolve_target(&origin, "/v1/cells?limit=1")
                .unwrap()
                .as_str(),
            "https://example.com/v1/cells?limit=1"
        );
        for target in [
            "https://attacker.invalid/path",
            "//attacker.invalid/path",
            "/path#fragment",
            "/path\\smuggle",
            "/path\r\nx: y",
        ] {
            assert!(
                resolve_target(&origin, target).is_err(),
                "accepted {target:?}"
            );
        }

        let headers = authoritative_headers(
            vec![
                ("X-CELLD-CELL".into(), "spoof-cell".into()),
                ("x-celld-cell".into(), "second-spoof-cell".into()),
                ("x-celld-AUDIENCE".into(), "spoof-audience".into()),
                ("X-CELLD-AUDIENCE".into(), "second-spoof-audience".into()),
                ("X-Celld-Request-Id".into(), "spoof-request".into()),
                ("x-celld-request-id".into(), "second-spoof-request".into()),
                ("host".into(), "attacker.invalid".into()),
                ("x-ordinary".into(), "kept".into()),
            ],
            "real-cell",
            "real-audience",
            "real-request",
        )
        .unwrap();
        assert_eq!(headers.get_all(CELL_HEADER).iter().count(), 1);
        assert_eq!(headers[CELL_HEADER], "real-cell");
        assert_eq!(headers[AUDIENCE_HEADER], "real-audience");
        assert_eq!(headers[REQUEST_ID_HEADER], "real-request");
        assert_eq!(headers["x-ordinary"], "kept");
        assert!(!headers.contains_key(HOST));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancellation_wins_at_the_send_linearization_point() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let event_lease = Arc::new(ActiveEventLease::new());
        event_lease.revoke();
        let request = BoundHttpRequest {
            authority: ActiveCellAuthority {
                scope: "Cell:scope".into(),
                epoch: 7,
                name: "canonical-cell".into(),
            },
            binding: OutboundHttpBinding {
                binding: "CONTROL".into(),
                origin: Url::parse(&origin).unwrap(),
                audience: "control-v1".into(),
            },
            target: "/capture".into(),
            method: "POST".into(),
            body: b"body".to_vec(),
            headers: Vec::new(),
            write_position: None,
            event_lease,
        };
        let result = request
            .prepare()
            .and_then(PreparedBoundHttpRequest::handoff);
        let error = match result {
            Ok(_) => panic!("cancelled active event issued"),
            Err(error) => error,
        };
        assert!(format!("{error:#}").contains("caller stopped"));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), listener.accept())
                .await
                .is_err()
        );
    }
}
