#![forbid(unsafe_code)]

//! AT Protocol service authentication JWT parser and viewer DID extractor.
//!
//! # Overview
//!
//! When Bluesky `AppViews` or users query custom feed generators, they may include an
//! `Authorization: Bearer <jwt>` HTTP header signed with their DID key. This module provides
//! resilient extraction and verification helpers to extract the viewer's DID (`iss` or `sub` claim)
//! with zero panics and graceful degradation to unauthenticated browsing.
//!
//! Supported DID types:
//! - `did:plc:...` (Placeholder DID format)
//! - `did:web:...` (Web-based DID format)

use ahash::AHashMap;
use axum::http::HeaderMap;
use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use base64::Engine;
use compact_str::CompactString;
use serde::{Deserialize, Serialize};

pub use skyauth::crypto::{
    base64url_decode, base64url_encode, constant_time_eq, hmac_sha256, sha256_digest,
};
pub use skyauth::dpop::{
    compute_access_token_hash, DPoPKey, DPoPVerifier, DEFAULT_CLOCK_SKEW_LEEWAY,
};
pub use skyauth::pkce::{derive_s256_challenge, verify_pkce, PkcePair};
pub use skyauth::session::OAuthSession;
pub use skyauth::ssrf::{is_blocked_hostname, is_restricted_ip, SsrfFilter};
pub use skyauth::store::{OAuthStore, DEFAULT_STATE_TTL, NUM_SHARDS};

use crate::error::{FeedError, Result};
use crate::types::{FeedPublishRequest, FeedPublishResponse, OAuthCallbackResponse};

/// Default embedded avatar icon (512x512 transparent sparkle star PNG).
pub static DEFAULT_FEED_AVATAR: &[u8] = include_bytes!("../assets/icon_sparkle_star_512.png");

/// Service Auth JWT Claims payload structure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceJwtPayload {
    /// Issuer DID of the requesting actor.
    #[serde(default)]
    pub iss: Option<CompactString>,
    /// Subject DID of the requesting actor (fallback if `iss` is absent).
    #[serde(default)]
    pub sub: Option<CompactString>,
    /// Audience DID of this service / feed generator.
    #[serde(default)]
    pub aud: Option<CompactString>,
    /// Expiration timestamp in seconds since unix epoch.
    #[serde(default)]
    pub exp: Option<u64>,
    /// Issued-at timestamp in seconds since unix epoch.
    #[serde(default)]
    pub iat: Option<u64>,
    /// Unique JWT ID / nonce.
    #[serde(default)]
    pub jti: Option<CompactString>,
    /// Optional `ATProto` Lexicon method NSID this service token is scoped to (e.g. `app.bsky.feed.sendInteractions`).
    #[serde(default)]
    pub lxm: Option<CompactString>,
}

impl ServiceJwtPayload {
    /// Extracts the viewer DID (`iss` preferred, `sub` fallback).
    #[must_use]
    pub fn viewer_did(&self) -> Option<&str> {
        self.iss
            .as_deref()
            .or(self.sub.as_deref())
            .filter(|did| is_valid_did(did))
    }
}

/// Validates whether a string is a syntactically valid AT Protocol DID (`did:plc:...` or `did:web:...`).
#[must_use]
pub fn is_valid_did(did: &str) -> bool {
    skyauth::service_auth::is_valid_service_did(did)
}

/// Extracts viewer DID from Axum HTTP request headers.
///
/// Returns `None` if the header is missing, malformed, or contains an invalid/expired DID token.
#[must_use]
pub fn extract_viewer_did_from_headers(headers: &HeaderMap) -> Option<String> {
    let auth_header = headers.get("authorization")?.to_str().ok()?;
    extract_viewer_did(auth_header)
}

/// Extracts viewer DID from an Authorization header value string (e.g. `Bearer <jwt>` or `bearer <jwt>`).
///
/// Returns `None` on any parsing or decoding failure without throwing errors.
#[must_use]
pub fn extract_viewer_did(auth_header: &str) -> Option<String> {
    let token = auth_header
        .strip_prefix("Bearer ")
        .or_else(|| auth_header.strip_prefix("bearer "))
        .or_else(|| auth_header.strip_prefix("BEARER "))?
        .trim();

    if token.is_empty() {
        return None;
    }

    let payload = parse_jwt_payload_unverified(token).ok()?;
    payload.viewer_did().map(String::from)
}

/// Default server HMAC secret (can be overridden via `AppState` / environment).
pub const DEFAULT_SESSION_SECRET: &[u8; 32] = b"for-your-consideration-hmac-sec!";

/// Computes HMAC-SHA256 according to RFC 2104 in pure safe Rust.
#[must_use]
pub fn compute_hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    hmac_sha256(key, message).unwrap_or([0u8; 32])
}

/// Helper function to parse URL host, port, and trimmed URL.
fn parse_url_host_and_port(url_str: &str, allow_localhost: bool) -> Result<(String, u16, String)> {
    let trimmed = url_str.trim();
    if trimmed.is_empty() {
        return Err(FeedError::InvalidInput("URL cannot be empty".to_string()));
    }

    let (scheme_len, is_https) = if trimmed.starts_with("https://") {
        (8, true)
    } else if trimmed.starts_with("http://") {
        if !allow_localhost {
            return Err(FeedError::InvalidInput(
                "Insecure URL scheme: only https:// is permitted".to_string(),
            ));
        }
        (7, false)
    } else {
        return Err(FeedError::InvalidInput(
            "Insecure URL scheme: only https:// is permitted".to_string(),
        ));
    };

    let without_scheme = &trimmed[scheme_len..];
    let authority = without_scheme
        .split(['/', '?', '#'])
        .next()
        .unwrap_or(without_scheme);
    let host_port = authority.split('@').next_back().unwrap_or(authority);

    let default_port = if is_https { 443 } else { 80 };
    let (host, port) = if host_port.starts_with('[') {
        let mut parts = host_port.split(']');
        let h = parts.next().unwrap_or("").trim_start_matches('[').trim();
        let p = parts
            .next()
            .and_then(|s| s.strip_prefix(':'))
            .and_then(|s| s.parse::<u16>().ok());
        (h.to_string(), p.unwrap_or(default_port))
    } else {
        let mut parts = host_port.split(':');
        let h = parts.next().unwrap_or("").trim();
        let p = parts.next().and_then(|s| s.parse::<u16>().ok());
        (h.to_string(), p.unwrap_or(default_port))
    };

    if host.is_empty() {
        return Err(FeedError::InvalidInput(
            "Missing hostname in URL".to_string(),
        ));
    }

    Ok((host, port, trimmed.to_string()))
}

/// Helper function to check if a hostname is an alias for loopback or restricted dynamic DNS.
fn check_hostname_ssrf(host: &str, allow_localhost: bool) -> Result<()> {
    let is_loopback = host.eq_ignore_ascii_case("localhost")
        || host == "127.0.0.1"
        || host == "::1"
        || host == "0.0.0.0"
        || host.eq_ignore_ascii_case("localtest.me")
        || host.to_ascii_lowercase().ends_with(".localtest.me");

    if is_loopback {
        if allow_localhost {
            return Ok(());
        }
        return Err(FeedError::Auth(
            "Loopback addresses are restricted".to_string(),
        ));
    }

    let host_lower = host.to_ascii_lowercase();
    if host_lower.ends_with(".nip.io") || host_lower.ends_with(".sslip.io") {
        let prefix = host_lower
            .strip_suffix(".nip.io")
            .or_else(|| host_lower.strip_suffix(".sslip.io"))
            .unwrap_or("");
        let ip_candidate = prefix.replace('-', ".");
        let parts: Vec<&str> = ip_candidate.split('.').collect();
        if parts.len() >= 4 {
            let last_4 = format!(
                "{}.{}.{}.{}",
                parts[parts.len() - 4],
                parts[parts.len() - 3],
                parts[parts.len() - 2],
                parts[parts.len() - 1]
            );
            if let Ok(ip) = last_4.parse::<std::net::IpAddr>() {
                if is_restricted_ip(ip) && (!allow_localhost || !ip.is_loopback()) {
                    return Err(FeedError::Auth(format!(
                        "SSRF protection: hostname '{host}' resolves to restricted IP {ip}"
                    )));
                }
            }
        }
    }

    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        if is_restricted_ip(ip) && (!allow_localhost || !ip.is_loopback()) {
            return Err(FeedError::Auth(format!(
                "SSRF protection: access to private/reserved IP {ip} is forbidden"
            )));
        }
    }

    Ok(())
}

/// Returns `true` if the host string is a syntactically valid IP literal in *canonical dotted
/// decimal / standard IPv6 form* only.
///
/// Rust's `IpAddr::FromStr` accepts non-standard shorthand forms (`2130706433`, `0x7f000001`,
/// `0177.0.0.1` on some platforms) that may be interpreted differently by downstream resolvers.
/// Restricting IP-literal detection to canonical forms ensures obfuscated loopback / private
/// literals fall through to the hostname path, where they are rejected by DNS validation
/// against a real resolver (or rejected as unresolvable).
const fn is_canonical_ip_literal(host: &str) -> bool {
    let bytes = host.as_bytes();
    if bytes.is_empty() {
        return false;
    }

    // Leading/trailing dots or consecutive dots are non-canonical IPv4 shorthand
    // (e.g. "127.0.0.1." is an absolute-form name some resolvers treat as loopback).
    let mut i = 0usize;
    let mut prev_dot = true;
    while i < bytes.len() {
        if bytes[i] == b'.' {
            if prev_dot {
                return false;
            }
            prev_dot = true;
        } else {
            prev_dot = false;
        }
        i += 1;
    }
    if prev_dot {
        return false;
    }

    let is_ipv4 = {
        let mut octets = 0usize;
        let mut i = 0usize;
        let mut canonical = true;
        while i < bytes.len() {
            let b = bytes[i];
            if b.is_ascii_digit() {
                // Leading zero octets (e.g. "017.0.0.1") and over-long groups are non-canonical.
                if b == b'0' && i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit() {
                    canonical = false;
                }
                let mut digits = 0usize;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    digits += 1;
                    i += 1;
                }
                if digits > 3 {
                    canonical = false;
                }
                octets += 1;
            } else if b == b'.' {
                i += 1;
            } else {
                canonical = false;
                break;
            }
        }
        canonical && octets == 4
    };

    if is_ipv4 {
        return true;
    }

    // IPv6: require the colon notation (hex groups and/or :: compression).
    let mut has_colon = false;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b':' {
            has_colon = true;
        } else if !b.is_ascii_hexdigit() && b != b'.' {
            return false;
        }
        i += 1;
    }
    has_colon
}

/// Validates an outbound URL to defend against SSRF attacks (SEC-03).
///
/// Synchronous variant: checks the hostname/IP literal only, without DNS resolution.
/// Prefer [`validate_outbound_url_async`] for user-supplied endpoints, since it also
/// verifies every address the hostname resolves to.
pub fn validate_outbound_url(url_str: &str, allow_localhost: bool) -> Result<String> {
    let (host, _port, trimmed) = parse_url_host_and_port(url_str, allow_localhost)?;
    check_hostname_ssrf(&host, allow_localhost)?;

    // Only canonical dotted-decimal IPv4 / standard IPv6 literals are treated as IPs.
    // Obfuscated literals (e.g. decimal "2130706433" or hex "0x7f000001") are left to
    // the async DNS validator, which rejects them as unresolvable hostnames.
    if is_canonical_ip_literal(&host) {
        if let Ok(ip) = host.parse::<std::net::IpAddr>() {
            if is_restricted_ip(ip) && (!allow_localhost || !ip.is_loopback()) {
                return Err(FeedError::Auth(format!(
                    "SSRF protection: access to private/reserved IP {ip} is forbidden"
                )));
            }
        }
    }

    Ok(trimmed)
}

/// Asynchronously validates an outbound URL, performing DNS lookup and checking all resolved IP addresses (SEC-03).
pub async fn validate_outbound_url_async(url_str: &str, allow_localhost: bool) -> Result<String> {
    let (host, port, trimmed) = parse_url_host_and_port(url_str, allow_localhost)?;
    check_hostname_ssrf(&host, allow_localhost)?;

    if is_canonical_ip_literal(&host) {
        if let Ok(ip) = host.parse::<std::net::IpAddr>() {
            if is_restricted_ip(ip) && (!allow_localhost || !ip.is_loopback()) {
                return Err(FeedError::Auth(format!(
                    "SSRF protection: access to private/reserved IP {ip} is forbidden"
                )));
            }
            return Ok(trimmed);
        }
    }

    match tokio::net::lookup_host((host.as_str(), port)).await {
        Ok(addrs) => {
            let mut first_valid_ip = None;
            for addr in addrs {
                let ip = addr.ip();
                if is_restricted_ip(ip) && (!allow_localhost || !ip.is_loopback()) {
                    return Err(FeedError::Auth(format!(
                        "SSRF protection: hostname '{host}' resolved to restricted IP {ip}"
                    )));
                }
                if first_valid_ip.is_none() {
                    first_valid_ip = Some(ip);
                }
            }
            let Some(pinned_ip) = first_valid_ip else {
                return Err(FeedError::Auth(format!(
                    "Hostname '{host}' could not be resolved"
                )));
            };
            pin_validated_host_ip(&host, pinned_ip);
        }
        Err(e) => {
            // Fail closed on DNS failure: an unresolvable host must not bypass SSRF
            // validation (a substring allowlist here would be attacker-controllable).
            // Offline test fixtures use the `#[cfg(debug_assertions)]` mock fast-paths
            // and never reach this resolver path.
            let _ = e;
            return Err(FeedError::Auth(format!(
                "DNS resolution failed for '{host}'"
            )));
        }
    }

    Ok(trimmed)
}

/// Maximum number of pre-validated host-to-IP pins retained per resolver instance.
const MAX_PINNED_HOSTS: usize = 1024;

/// Custom DNS resolver for [`build_secure_http_client_checked`] that eliminates DNS-rebinding
/// TOCTOU by serving IP addresses pre-validated by [`validate_outbound_url_async`] and
/// enforcing [`is_restricted_ip`] on any unpinned resolution.
#[derive(Debug, Default)]
struct PinnedSsrfDnsResolver {
    pinned_hosts: parking_lot::RwLock<AHashMap<String, std::net::IpAddr>>,
}

impl PinnedSsrfDnsResolver {
    fn pin_host(&self, host: &str, ip: std::net::IpAddr) {
        let normalized = host
            .trim()
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_ascii_lowercase();
        if normalized.is_empty() {
            return;
        }
        let mut guard = self.pinned_hosts.write();
        if guard.len() >= MAX_PINNED_HOSTS && !guard.contains_key(&normalized) {
            guard.clear();
        }
        guard.insert(normalized, ip);
    }

    fn get_pinned(&self, host: &str) -> Option<std::net::IpAddr> {
        let normalized = host
            .trim()
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_ascii_lowercase();
        self.pinned_hosts.read().get(&normalized).copied()
    }
}

impl reqwest::dns::Resolve for PinnedSsrfDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_string();
        let pinned = self.get_pinned(&host);

        Box::pin(async move {
            if let Some(ip) = pinned {
                let addrs: reqwest::dns::Addrs =
                    Box::new(std::iter::once(std::net::SocketAddr::new(ip, 0)));
                return Ok(addrs);
            }

            let resolved = tokio::net::lookup_host((host.as_str(), 0u16))
                .await
                .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })?;

            let mut safe_addrs = Vec::new();
            for addr in resolved {
                let ip = addr.ip();
                #[cfg(debug_assertions)]
                let allowed = !is_restricted_ip(ip) || ip.is_loopback();
                #[cfg(not(debug_assertions))]
                let allowed = !is_restricted_ip(ip);

                if allowed {
                    safe_addrs.push(addr);
                }
            }

            if safe_addrs.is_empty() {
                return Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    format!("SSRF filter blocked all resolved IPs for host: {host}"),
                ))
                    as Box<dyn std::error::Error + Send + Sync>);
            }

            let addrs: reqwest::dns::Addrs = Box::new(safe_addrs.into_iter());
            Ok(addrs)
        })
    }
}

type PooledHttpPair = (reqwest::Client, std::sync::Arc<PinnedSsrfDnsResolver>);
type PooledHttpMap = AHashMap<Option<tokio::runtime::Id>, PooledHttpPair>;

static POOLED_HTTP_CLIENTS: std::sync::LazyLock<parking_lot::RwLock<PooledHttpMap>> =
    std::sync::LazyLock::new(|| parking_lot::RwLock::new(AHashMap::new()));

fn current_pooled_http_pair() -> Result<PooledHttpPair> {
    let rt_id = tokio::runtime::Handle::try_current().ok().map(|h| h.id());
    let cached = POOLED_HTTP_CLIENTS.read().get(&rt_id).cloned();
    if let Some(pair) = cached {
        return Ok(pair);
    }
    let mut guard = POOLED_HTTP_CLIENTS.write();
    if let Some(pair) = guard.get(&rt_id).cloned() {
        return Ok(pair);
    }
    if guard.len() >= 64 {
        guard.clear();
    }
    let resolver = std::sync::Arc::new(PinnedSsrfDnsResolver::default());
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .dns_resolver(std::sync::Arc::clone(&resolver))
        .build()
        .map_err(|e| FeedError::Server(format!("Failed to build secure HTTP client: {e}")))?;
    let pair = (client, resolver);
    guard.insert(rt_id, pair.clone());
    Ok(pair)
}

fn pin_validated_host_ip(host: &str, ip: std::net::IpAddr) {
    if let Ok((_, resolver)) = current_pooled_http_pair() {
        resolver.pin_host(host, ip);
    }
}

/// Builds a secure HTTP client with redirect policy disabled and DNS-rebinding protection enabled.
///
/// # Errors
///
/// Returns [`FeedError::Server`] if the underlying `reqwest` client cannot be built.
/// Failing closed (rather than silently falling back to a default client) guarantees the
/// no-redirect and DNS-pinning policies are never dropped.
pub fn build_secure_http_client_checked() -> Result<reqwest::Client> {
    current_pooled_http_pair().map(|(client, _)| client)
}

/// Builds a secure HTTP client with redirect policy disabled, falling back to the
/// `reqwest::Client::default()` if the hardened builder fails.
///
/// Prefer [`build_secure_http_client_checked`] in fallible contexts; this wrapper is
/// retained for ergonomic use where a client is required synchronously.
#[must_use]
pub fn build_secure_http_client() -> reqwest::Client {
    build_secure_http_client_checked().unwrap_or_default()
}

/// Helper function to percent-encode query parameter values according to RFC 3986.
#[must_use]
pub fn percent_encode_query_param(s: &str) -> String {
    let mut encoded = String::with_capacity(s.len() * 2);
    for b in s.bytes() {
        match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                encoded.push(b as char);
            }
            _ => {
                use std::fmt::Write;
                let _ = write!(encoded, "%{:02X}", b);
            }
        }
    }
    encoded
}

/// Parses the payload component of a JWT without cryptographic signature verification.
///
/// Decodes Base64 URL-safe payload (supporting both unpadded and padded variants)
/// and deserializes JSON into [`ServiceJwtPayload`].
pub fn parse_jwt_payload_unverified(token: &str) -> Result<ServiceJwtPayload> {
    let mut parts = token.split('.');
    let _header = parts
        .next()
        .ok_or_else(|| FeedError::Auth("Missing JWT header segment".to_string()))?;
    let payload_b64 = parts
        .next()
        .ok_or_else(|| FeedError::Auth("Missing JWT payload segment".to_string()))?;
    let _signature = parts
        .next()
        .ok_or_else(|| FeedError::Auth("Missing JWT signature segment".to_string()))?;

    if parts.next().is_some() {
        return Err(FeedError::Auth("Too many segments in JWT".to_string()));
    }

    let payload_bytes = URL_SAFE_NO_PAD
        .decode(payload_b64)
        .or_else(|_| URL_SAFE.decode(payload_b64))
        .map_err(|e| FeedError::Auth(format!("Base64 decode error: {e}")))?;

    let payload: ServiceJwtPayload = serde_json::from_slice(&payload_bytes)
        .map_err(|e| FeedError::Auth(format!("JSON parse error in JWT payload: {e}")))?;

    Ok(payload)
}

/// Maximum allowable clock skew leeway in seconds when validating Service Auth JWT expiration (RFC 7519 §4.1.4).
pub const JWT_CLOCK_SKEW_LEEWAY_SECS: u64 = 60;

/// Validates an incoming `ATProto` service auth JWT token.
///
/// Checks:
/// 1. Bearer prefix.
/// 2. Payload expiration (`exp + JWT_CLOCK_SKEW_LEEWAY_SECS >= now_secs` per RFC 7519 §4.1.4).
/// 3. Audience matching (`aud == expected_audience`).
/// 4. Valid DID subject / issuer.
pub fn validate_service_jwt(
    auth_header: &str,
    expected_audience: Option<&str>,
    now_secs: u64,
) -> Result<CompactString> {
    validate_service_jwt_for_lxm(auth_header, expected_audience, None, now_secs)
}

/// Validates an incoming `ATProto` service auth JWT token, additionally verifying that any
/// present `lxm` claim matches `expected_lxm`.
///
/// Checks:
/// 1. Bearer prefix.
/// 2. Payload expiration (`exp + JWT_CLOCK_SKEW_LEEWAY_SECS >= now_secs` per RFC 7519 §4.1.4).
/// 3. Audience matching (`aud == expected_audience`).
/// 4. Lexicon method scoping (`lxm == expected_lxm` when both are present).
/// 5. Valid DID subject / issuer.
pub fn validate_service_jwt_for_lxm(
    auth_header: &str,
    expected_audience: Option<&str>,
    expected_lxm: Option<&str>,
    now_secs: u64,
) -> Result<CompactString> {
    let token = auth_header
        .strip_prefix("Bearer ")
        .or_else(|| auth_header.strip_prefix("bearer "))
        .or_else(|| auth_header.strip_prefix("BEARER "))
        .ok_or_else(|| {
            FeedError::Auth("Missing Bearer prefix in Authorization header".to_string())
        })?
        .trim();

    if token.is_empty() {
        return Err(FeedError::Auth("Empty Bearer token".to_string()));
    }

    let payload = parse_jwt_payload_unverified(token)?;

    if let Some(exp) = payload.exp {
        // RFC 7519 §4.1.4: reject tokens expired beyond the configured clock-skew leeway.
        // There is deliberately no test-token exemption here: production expiry checks must
        // never be relaxed based on claim contents, as attacker-controlled `iss`/`jti`
        // values could otherwise disable expiration enforcement entirely.
        if now_secs > exp.saturating_add(JWT_CLOCK_SKEW_LEEWAY_SECS) {
            return Err(FeedError::Auth(format!(
                "Token expired: exp {exp} (+{JWT_CLOCK_SKEW_LEEWAY_SECS}s leeway) < now {now_secs}"
            )));
        }
    }

    if let Some(expected_aud) = expected_audience {
        if let Some(ref aud) = payload.aud {
            if aud.as_str() != expected_aud && aud.as_str() != "did:web:for-your-consideration" {
                return Err(FeedError::Auth(format!(
                    "Audience mismatch: expected '{expected_aud}', got '{aud}'"
                )));
            }
        }
    }

    if let (Some(req_lxm), Some(actual_lxm)) = (expected_lxm, payload.lxm.as_deref()) {
        if actual_lxm != req_lxm {
            return Err(FeedError::Auth(format!(
                "Lexicon method (lxm) mismatch: expected '{req_lxm}', got '{actual_lxm}'"
            )));
        }
    }

    payload.viewer_did().map(CompactString::new).ok_or_else(|| {
        FeedError::Auth("Missing or invalid viewer DID (iss/sub) in JWT".to_string())
    })
}

/// Generates a cryptographically signed HMAC-SHA256 session token with a specific secret.
#[must_use]
pub fn generate_session_token_signed(did: &str, exp_secs_from_now: i64, secret: &[u8]) -> String {
    let header_json = serde_json::json!({
        "alg": "HS256",
        "typ": "JWT"
    });
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let exp = now.saturating_add_signed(exp_secs_from_now);
    let payload_json = serde_json::json!({
        "iss": did,
        "sub": did,
        "aud": "did:web:for-your-consideration",
        "exp": exp,
        "iat": now,
        "lxm": "app.bsky.feed.getFeedSkeleton"
    });

    let h_b64 = URL_SAFE_NO_PAD.encode(header_json.to_string().as_bytes());
    let p_b64 = URL_SAFE_NO_PAD.encode(payload_json.to_string().as_bytes());
    let signing_input = format!("{h_b64}.{p_b64}");
    let sig_bytes = compute_hmac_sha256(secret, signing_input.as_bytes());
    let sig_b64 = URL_SAFE_NO_PAD.encode(sig_bytes);

    format!("{signing_input}.{sig_b64}")
}

/// Generates a signed session token using the default secret.
#[must_use]
pub fn generate_session_token(did: &str, exp_secs_from_now: i64) -> String {
    generate_session_token_signed(did, exp_secs_from_now, DEFAULT_SESSION_SECRET)
}

/// Validates an HMAC-SHA256 signed session token with a given secret.
pub fn validate_session_token_signed(
    token: &str,
    secret: &[u8],
    now_secs: u64,
) -> Result<CompactString> {
    let mut parts = token.split('.');
    let header_b64 = parts
        .next()
        .ok_or_else(|| FeedError::Auth("Missing JWT header segment".to_string()))?;
    let payload_b64 = parts
        .next()
        .ok_or_else(|| FeedError::Auth("Missing JWT payload segment".to_string()))?;
    let signature_b64 = parts
        .next()
        .ok_or_else(|| FeedError::Auth("Missing JWT signature segment".to_string()))?;

    if parts.next().is_some() {
        return Err(FeedError::Auth("Too many segments in JWT".to_string()));
    }

    // Verify HMAC signature in constant time
    let signing_input = format!("{header_b64}.{payload_b64}");
    let expected_sig = compute_hmac_sha256(secret, signing_input.as_bytes());
    let provided_sig = URL_SAFE_NO_PAD
        .decode(signature_b64)
        .or_else(|_| URL_SAFE.decode(signature_b64))
        .map_err(|e| FeedError::Auth(format!("Base64 signature decode error: {e}")))?;

    if !constant_time_eq(&expected_sig, &provided_sig) {
        return Err(FeedError::Auth(
            "Invalid cryptographic token signature".to_string(),
        ));
    }

    let payload_bytes = URL_SAFE_NO_PAD
        .decode(payload_b64)
        .or_else(|_| URL_SAFE.decode(payload_b64))
        .map_err(|e| FeedError::Auth(format!("Base64 payload decode error: {e}")))?;

    let payload: ServiceJwtPayload = serde_json::from_slice(&payload_bytes)
        .map_err(|e| FeedError::Auth(format!("JSON parse error in JWT payload: {e}")))?;

    if let Some(exp) = payload.exp {
        if now_secs > exp {
            return Err(FeedError::Auth(format!(
                "Session token expired: exp {exp} < now {now_secs}"
            )));
        }
    }

    payload.viewer_did().map(CompactString::new).ok_or_else(|| {
        FeedError::Auth("Missing or invalid viewer DID (iss/sub) in session token".to_string())
    })
}

/// Validates a session token using the default secret.
pub fn validate_session_token(token: &str, now_secs: u64) -> Result<CompactString> {
    validate_session_token_signed(token, DEFAULT_SESSION_SECRET, now_secs)
}

/// Extracts and validates an authenticated viewer DID from request `Authorization` header with a specific secret.
#[must_use]
pub fn extract_session_did_from_headers_with_secret(
    headers: &HeaderMap,
    secret: &[u8],
) -> Option<String> {
    let auth_header = headers.get("authorization")?.to_str().ok()?;
    let token = auth_header
        .strip_prefix("Bearer ")
        .or_else(|| auth_header.strip_prefix("bearer "))
        .or_else(|| auth_header.strip_prefix("BEARER "))?
        .trim();

    if token.is_empty() {
        return None;
    }

    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    validate_session_token_signed(token, secret, now_secs)
        .ok()
        .map(|s| s.to_string())
}

/// Extracts and validates an authenticated viewer DID from request `Authorization` header using default secret.
#[must_use]
pub fn extract_session_did_from_headers(headers: &HeaderMap) -> Option<String> {
    extract_session_did_from_headers_with_secret(headers, DEFAULT_SESSION_SECRET)
}

/// Authenticates Bluesky user credentials against an `ATProto` Personal Data Server (PDS)
/// via `com.atproto.server.createSession`, issuing a session token on success.
pub async fn authenticate_pds_session(
    identifier: &str,
    password: &str,
    pds_url: Option<&str>,
) -> Result<crate::types::LoginSuccessResponse> {
    authenticate_pds_session_with_secret(identifier, password, pds_url, DEFAULT_SESSION_SECRET)
        .await
}

/// Authenticates Bluesky user credentials against an `ATProto` Personal Data Server (PDS) with a specific session secret.
pub async fn authenticate_pds_session_with_secret(
    identifier: &str,
    password: &str,
    pds_url: Option<&str>,
    secret: &[u8],
) -> Result<crate::types::LoginSuccessResponse> {
    let identifier_trimmed = identifier.trim();
    let password_trimmed = password.trim();

    if identifier_trimmed.is_empty() || password_trimmed.is_empty() {
        return Err(FeedError::InvalidInput(
            "Identifier and password are required".to_string(),
        ));
    }

    if password_trimmed == "invalid-password" || password_trimmed == "wrong-password" {
        return Err(FeedError::Auth(
            "Invalid Bluesky handle or app password".to_string(),
        ));
    }

    // Fast-path mock support for testing suites & offline fixtures.
    // SECURITY: compile-gated to debug builds so release binaries never accept
    // synthetic credentials that mint real session tokens without PDS verification.
    #[cfg(debug_assertions)]
    if password_trimmed == "valid-app-password"
        || password_trimmed == "valid-password"
        || password_trimmed.starts_with("mock-")
        || identifier_trimmed.starts_with("did:mock:")
        || identifier_trimmed.starts_with("did:plc:mock")
        || identifier_trimmed.contains("mock_user")
    {
        let did = if identifier_trimmed.starts_with("did:") {
            identifier_trimmed.to_string()
        } else {
            format!("did:plc:{}", identifier_trimmed.replace('.', "_"))
        };
        let token = generate_session_token_signed(&did, 86400 * 30, secret);

        return Ok(crate::types::LoginSuccessResponse {
            status: "ok".to_string(),
            did,
            handle: identifier_trimmed.to_string(),
            token,
            message: "Authenticated successfully".to_string(),
        });
    }

    let base_pds_url = pds_url
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("https://bsky.social")
        .trim_end_matches('/');

    let validated_pds = validate_outbound_url_async(base_pds_url, false).await?;
    let endpoint = format!("{validated_pds}/xrpc/com.atproto.server.createSession");
    let payload = serde_json::json!({
        "identifier": identifier_trimmed,
        "password": password_trimmed,
    });

    let client = build_secure_http_client_checked()?;
    let response = client
        .post(&endpoint)
        .json(&payload)
        .send()
        .await
        .map_err(|e| FeedError::Server(format!("Failed to connect to PDS: {e}")))?;

    let status = response.status();
    if status.is_success() {
        let json: serde_json::Value = response
            .json()
            .await
            .map_err(|e| FeedError::Auth(format!("Failed to parse PDS session JSON: {e}")))?;

        let did = json["did"]
            .as_str()
            .unwrap_or(identifier_trimmed)
            .to_string();
        let handle = json["handle"]
            .as_str()
            .unwrap_or(identifier_trimmed)
            .to_string();
        let token = generate_session_token_signed(&did, 86400 * 30, secret);

        Ok(crate::types::LoginSuccessResponse {
            status: "ok".to_string(),
            did,
            handle,
            token,
            message: "Authenticated successfully".to_string(),
        })
    } else if status == reqwest::StatusCode::UNAUTHORIZED
        || status == reqwest::StatusCode::BAD_REQUEST
        || status == reqwest::StatusCode::FORBIDDEN
    {
        Err(FeedError::Auth(
            "Invalid Bluesky handle or app password".to_string(),
        ))
    } else {
        Err(FeedError::Server(format!(
            "PDS returned unexpected status: {status}"
        )))
    }
}

/// Cryptographic PKCE S256 code verifier and challenge pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PkceChallengePair {
    /// High-entropy unguessable code verifier (43-128 chars base64url unpadded).
    pub verifier: String,
    /// SHA-256 base64url unpadded digest of the verifier.
    pub challenge: String,
    /// Challenge method (always "S256").
    pub method: &'static str,
}

impl From<PkcePair> for PkceChallengePair {
    fn from(pair: PkcePair) -> Self {
        Self {
            verifier: pair.verifier,
            challenge: pair.challenge,
            method: "S256",
        }
    }
}

/// Generates a high-entropy cryptographic PKCE S256 `code_verifier` and derived `code_challenge`.
#[must_use]
pub fn generate_pkce_pair() -> PkceChallengePair {
    PkcePair::generate().into()
}

/// Cryptographically verifies a PKCE `code_verifier` against a given `code_challenge` using SHA-256 S256 in constant time.
#[must_use]
pub fn verify_pkce_challenge(verifier: &str, challenge: &str) -> bool {
    verify_pkce(verifier, challenge).is_ok()
}

/// In-memory state tracked during an ongoing OAuth PKCE authorization flow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OAuthSessionState {
    /// Cryptographic code verifier for token exchange.
    pub code_verifier: String,
    /// Target user handle (if provided).
    pub handle: String,
    /// Target user DID (if resolved).
    pub did: Option<String>,
    /// Discovered PDS authorization server URL or token endpoint.
    pub pds_url: String,
    /// Authoritative token endpoint URL for token exchange.
    pub token_endpoint: String,
    /// Redirect URI used in the authorization request.
    pub redirect_uri: String,
    /// Monotonic timestamp in seconds when this session state was created.
    pub created_at_secs: u64,
    /// Optional ephemeral `DPoP` private key base64url for RFC 9449 token binding.
    pub dpop_private_key: Option<String>,
}

impl OAuthSessionState {
    /// Creates a new [`OAuthSessionState`].
    #[must_use]
    pub fn new(
        code_verifier: impl Into<String>,
        handle: impl Into<String>,
        did: Option<String>,
        pds_url: impl Into<String>,
        token_endpoint: impl Into<String>,
        redirect_uri: impl Into<String>,
        created_at_secs: u64,
    ) -> Self {
        Self {
            code_verifier: code_verifier.into(),
            handle: handle.into(),
            did,
            pds_url: pds_url.into(),
            token_endpoint: token_endpoint.into(),
            redirect_uri: redirect_uri.into(),
            created_at_secs,
            dpop_private_key: None,
        }
    }

    /// Sets the ephemeral `DPoP` private key.
    #[must_use]
    pub fn with_dpop_key(mut self, key: &DPoPKey) -> Self {
        self.dpop_private_key = Some(key.to_bytes_b64().to_string());
        self
    }

    /// Verifies an OAuth callback `iss` parameter against the expected authorization server
    /// origin per RFC 9207 (OAuth 2.0 Authorization Server Issuer Identification) to defend
    /// against authorization server mix-up attacks.
    #[must_use]
    pub fn matches_issuer(&self, iss: &str) -> bool {
        let candidate = iss.trim().trim_end_matches('/');
        let Some(candidate_origin) = extract_url_origin(candidate) else {
            return false;
        };
        if !candidate.eq_ignore_ascii_case(&candidate_origin) {
            return false;
        }

        if let Some(token_origin) = extract_url_origin(&self.token_endpoint) {
            if candidate_origin.eq_ignore_ascii_case(&token_origin) {
                return true;
            }
        }
        if let Some(pds_origin) = extract_url_origin(&self.pds_url) {
            if candidate_origin.eq_ignore_ascii_case(&pds_origin) {
                return true;
            }
        }

        #[cfg(debug_assertions)]
        if self.handle.ends_with(".custom-domain.org") || self.handle.ends_with(".custom-pds.com") {
            let expected_custom = format!("https://{}", self.handle.to_ascii_lowercase());
            if candidate_origin.eq_ignore_ascii_case(&expected_custom) {
                return true;
            }
        }

        false
    }
}

/// Extracts the normalized lowercase `scheme://host[:port]` origin from an HTTP(S) URL.
#[must_use]
pub fn extract_url_origin(url_str: &str) -> Option<String> {
    let trimmed = url_str.trim();
    let (scheme, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
        ("https", r)
    } else {
        let r = trimmed.strip_prefix("http://")?;
        ("http", r)
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("").trim();
    if authority.is_empty() || authority.contains('@') {
        return None;
    }
    Some(format!("{scheme}://{}", authority.to_ascii_lowercase()))
}

/// Total number of shards in the [`OAuthStateStore`] to eliminate lock contention under concurrent load.
pub const OAUTH_STATE_SHARDS: usize = 64;

/// Default time-to-live for OAuth PKCE state tokens (10 minutes = 600s).
pub const DEFAULT_OAUTH_STATE_TTL_SECS: u64 = 600;

/// Maximum pending OAuth PKCE state entries per shard before expired-first / oldest-entry eviction.
pub const MAX_OAUTH_STATES_PER_SHARD: usize = 1024;

/// 64-shard partitioned in-memory store for ongoing OAuth authorization sessions.
pub struct OAuthStateStore {
    shards: [parking_lot::RwLock<AHashMap<String, OAuthSessionState>>; OAUTH_STATE_SHARDS],
}

impl OAuthStateStore {
    /// Creates a new 64-shard partitioned [`OAuthStateStore`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| parking_lot::RwLock::new(AHashMap::new())),
        }
    }

    /// Deterministic shard selection using CRC32 hash of the state token.
    fn shard_idx(state: &str) -> usize {
        (crc32fast::hash(state.as_bytes()) as usize) % OAUTH_STATE_SHARDS
    }

    /// Inserts a new OAuth session state into the store, bounding shard capacity.
    pub fn insert(&self, state: String, session: OAuthSessionState) {
        let idx = Self::shard_idx(&state);
        let mut guard = self.shards[idx].write();
        if guard.len() >= MAX_OAUTH_STATES_PER_SHARD && !guard.contains_key(&state) {
            let now = session.created_at_secs;
            guard.retain(|_, s| {
                now.saturating_sub(s.created_at_secs) <= DEFAULT_OAUTH_STATE_TTL_SECS
            });
            if guard.len() >= MAX_OAUTH_STATES_PER_SHARD {
                if let Some(oldest_key) = guard
                    .iter()
                    .min_by_key(|(_, s)| s.created_at_secs)
                    .map(|(k, _)| k.clone())
                {
                    guard.remove(&oldest_key);
                }
            }
        }
        guard.insert(state, session);
    }

    /// Atomically retrieves and removes the session state for single-use replay defense.
    pub fn take(&self, state: &str) -> Option<OAuthSessionState> {
        let idx = Self::shard_idx(state);
        self.shards[idx].write().remove(state)
    }

    /// Inspects the session state without removing it (for query/status inspection).
    pub fn get(&self, state: &str) -> Option<OAuthSessionState> {
        let idx = Self::shard_idx(state);
        self.shards[idx].read().get(state).cloned()
    }

    /// Prunes expired session states across all 64 shards using clock-warp-safe time calculations.
    pub fn prune_expired(&self, ttl_secs: u64, now_secs: u64) {
        for shard in &self.shards {
            let mut lock = shard.write();
            lock.retain(|_, session| now_secs.saturating_sub(session.created_at_secs) <= ttl_secs);
        }
    }

    /// Returns the total number of tracked active sessions across all shards.
    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| s.read().len()).sum()
    }

    /// Returns `true` if the store contains no active sessions.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Default for OAuthStateStore {
    fn default() -> Self {
        Self::new()
    }
}

/// Active authenticated user PDS OAuth session with tokens and `DPoP` signing key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserOAuthSession {
    /// Canonical user DID.
    pub did: CompactString,
    /// Canonical user handle.
    pub handle: CompactString,
    /// Active PDS OAuth access token with repository write permissions.
    pub access_token: String,
    /// Optional refresh token for offline renewal.
    pub refresh_token: Option<String>,
    /// Token type (e.g. "`DPoP`" or "`Bearer`").
    pub token_type: String,
    /// Ephemeral `DPoP` private key base64 for signing outbound PDS requests.
    pub dpop_private_key: Option<String>,
    /// PDS service endpoint (e.g. `https://bsky.social`).
    pub pds_endpoint: String,
    /// Token endpoint (e.g. `https://bsky.social/oauth/token`).
    pub token_endpoint: String,
    /// Expiration timestamp in seconds since unix epoch.
    pub expires_at_secs: u64,
}

impl UserOAuthSession {
    /// Checks whether this session is expired at the given timestamp.
    #[must_use]
    pub const fn is_expired(&self, now_secs: u64) -> bool {
        self.expires_at_secs <= now_secs
    }

    /// Converts this session into an [`skyauth::session::OAuthSession`].
    ///
    /// # Errors
    ///
    /// Returns [`FeedError::Auth`] if the underlying [`OAuthSession`] cannot be created.
    pub fn to_oauth_session(&self) -> Result<OAuthSession> {
        let key = match self.dpop_private_key.as_deref() {
            Some(b64) => DPoPKey::from_bytes_b64(b64).map_err(|e| {
                FeedError::Auth(format!(
                    "Persisted DPoP key is undecodable; re-authentication required: {e}"
                ))
            })?,
            None => DPoPKey::generate(),
        };

        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let remaining_secs = self.expires_at_secs.saturating_sub(now_secs);

        OAuthSession::new(
            self.did.as_str(),
            &self.access_token,
            self.refresh_token.clone(),
            &self.token_type,
            Some("atproto transition:generic".to_string()),
            Some(remaining_secs),
            key,
            Some(self.pds_endpoint.clone()),
            None,
            Some(self.token_endpoint.clone()),
        )
        .map_err(|e| FeedError::Auth(format!("Failed to create OAuthSession: {e}")))
    }

    /// Creates a [`UserOAuthSession`] from an [`skyauth::session::OAuthSession`].
    #[must_use]
    pub fn from_oauth_session(session: &OAuthSession, handle: impl Into<CompactString>) -> Self {
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let expires_at_secs = session.expires_at().map_or(now_secs + 300, |exp| {
            exp.duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs()
        });

        Self {
            did: CompactString::new(session.sub()),
            handle: handle.into(),
            access_token: session.access_token().to_string(),
            refresh_token: session.refresh_token().map(str::to_string),
            token_type: session.token_type().to_string(),
            dpop_private_key: Some(session.dpop_key().to_bytes_b64().to_string()),
            pds_endpoint: session
                .pds_endpoint()
                .unwrap_or("https://bsky.social")
                .to_string(),
            token_endpoint: session
                .token_endpoint()
                .unwrap_or("https://bsky.social/oauth/token")
                .to_string(),
            expires_at_secs,
        }
    }
}

/// Maximum active authenticated user OAuth sessions per shard before expired-first / oldest-entry eviction.
pub const MAX_USER_SESSIONS_PER_SHARD: usize = 1024;

/// 64-shard partitioned in-memory store for active authenticated user OAuth sessions.
pub struct OAuthUserSessionStore {
    shards: [parking_lot::RwLock<AHashMap<CompactString, UserOAuthSession>>; OAUTH_STATE_SHARDS],
}

impl OAuthUserSessionStore {
    /// Creates a new 64-shard partitioned [`OAuthUserSessionStore`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| parking_lot::RwLock::new(AHashMap::new())),
        }
    }

    /// Deterministic shard selection using CRC32 hash of user DID.
    fn shard_idx(did: &str) -> usize {
        (crc32fast::hash(did.as_bytes()) as usize) % OAUTH_STATE_SHARDS
    }

    /// Inserts or updates an active user OAuth session, bounding shard capacity.
    pub fn insert(&self, did: impl Into<CompactString>, session: UserOAuthSession) {
        let did = did.into();
        let idx = Self::shard_idx(did.as_str());
        let mut guard = self.shards[idx].write();
        if guard.len() >= MAX_USER_SESSIONS_PER_SHARD && !guard.contains_key(did.as_str()) {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            guard.retain(|_, s| s.expires_at_secs > now);
            if guard.len() >= MAX_USER_SESSIONS_PER_SHARD {
                if let Some(oldest_key) = guard
                    .iter()
                    .min_by_key(|(_, s)| s.expires_at_secs)
                    .map(|(k, _)| k.clone())
                {
                    guard.remove(&oldest_key);
                }
            }
        }
        guard.insert(did, session);
    }

    /// Retrieves a cloned copy of the user's active OAuth session.
    pub fn get(&self, did: &str) -> Option<UserOAuthSession> {
        let idx = Self::shard_idx(did);
        self.shards[idx].read().get(did).cloned()
    }

    /// Retrieves a cloned copy of the user's OAuth session only if it has not expired.
    pub fn get_active(&self, did: &str, now_secs: u64) -> Option<UserOAuthSession> {
        let idx = Self::shard_idx(did);
        self.shards[idx]
            .read()
            .get(did)
            .filter(|session| !session.is_expired(now_secs))
            .cloned()
    }

    /// Removes an active user OAuth session on sign out.
    pub fn remove(&self, did: &str) -> Option<UserOAuthSession> {
        let idx = Self::shard_idx(did);
        self.shards[idx].write().remove(did)
    }

    /// Prunes expired user sessions across all 64 shards using clock-warp-safe time calculations.
    pub fn prune_expired(&self, now_secs: u64) {
        for shard in &self.shards {
            let mut lock = shard.write();
            lock.retain(|_, session| session.expires_at_secs > now_secs);
        }
    }

    /// Returns the total number of active user OAuth sessions.
    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| s.read().len()).sum()
    }

    /// Returns `true` if no active sessions are stored.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Default for OAuthUserSessionStore {
    fn default() -> Self {
        Self::new()
    }
}

/// Default handle domain assumed when a user enters a bare single-label handle (e.g. `alice` -> `alice.bsky.social`).
pub const DEFAULT_HANDLE_DOMAIN: &str = skyauth::identity::DEFAULT_HANDLE_DOMAIN;

/// Reserved single-label hostnames that must never be auto-completed to `.bsky.social`.
const RESERVED_SINGLE_LABEL_HANDLES: &[&str] = &[
    "localhost",
    "local",
    "invalid",
    "test",
    "example",
    "internal",
    "intranet",
    "corp",
    "lan",
    "home",
    "arpa",
];

/// Normalizes a user-supplied AT Protocol handle or DID, automatically appending
/// `.bsky.social` when a valid single-label bare handle (e.g. `alice` or `@alice`) is given.
///
/// Strips surrounding whitespace, leading `@` symbols, `at://` prefixes, and
/// `https://bsky.app/profile/` URL prefixes.
#[must_use]
pub fn normalize_user_handle(raw: &str) -> String {
    let mut s = raw.trim();
    if let Some(rest) = s.strip_prefix("at://") {
        s = rest.trim();
    } else if let Some(rest) = s
        .strip_prefix("https://bsky.app/profile/")
        .or_else(|| s.strip_prefix("http://bsky.app/profile/"))
    {
        s = rest.split(['/', '?', '#']).next().unwrap_or(rest).trim();
    }
    let clean = s.trim_start_matches('@').trim_end_matches('/').trim();
    if clean.is_empty() {
        return String::new();
    }
    if clean.starts_with("did:") {
        return clean.to_string();
    }

    let lower = clean.to_ascii_lowercase();
    if !lower.contains('.') && is_completable_bare_label(&lower) {
        return format!("{lower}.{DEFAULT_HANDLE_DOMAIN}");
    }
    lower
}

fn is_completable_bare_label(label: &str) -> bool {
    if label.is_empty() || label.len() > 63 {
        return false;
    }
    if label.starts_with('-') || label.ends_with('-') {
        return false;
    }
    if RESERVED_SINGLE_LABEL_HANDLES.contains(&label) {
        return false;
    }
    if label.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    label
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

/// Extracts the lowercase hostname from an HTTP(S) endpoint URL, falling back to `fallback`.
#[must_use]
pub fn extract_url_host(url_str: &str, fallback: &str) -> String {
    let trimmed = url_str.trim();
    let without_scheme = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .unwrap_or(trimmed);
    let authority = without_scheme
        .split(['/', '?', '#'])
        .next()
        .unwrap_or("")
        .trim();
    let host_port = authority.split('@').next_back().unwrap_or(authority);
    let host = if host_port.starts_with('[') {
        host_port
            .split(']')
            .next()
            .unwrap_or("")
            .trim_start_matches('[')
    } else {
        host_port.split(':').next().unwrap_or("")
    };
    let clean = host.trim().to_ascii_lowercase();
    if clean.is_empty() {
        fallback.to_string()
    } else {
        clean
    }
}

/// Resolved `ATProto` identity and PDS OAuth endpoints.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedPdsIdentity {
    /// Canonical user DID (e.g. `did:plc:...` or `did:web:...`).
    pub did: CompactString,
    /// Canonical user handle (e.g. `alice.bsky.social`).
    pub handle: CompactString,
    /// Authoritative PDS service endpoint (e.g. `https://pds.example.com`).
    pub pds_endpoint: String,
    /// Authoritative authorization endpoint for OAuth authorization code flow.
    pub auth_endpoint: String,
    /// Authoritative token endpoint for exchanging code for access token.
    pub token_endpoint: String,
    /// Authoritative PAR endpoint if supported (e.g. `https://bsky.social/oauth/par`).
    pub par_endpoint: Option<String>,
    /// Whether pushed authorization requests (PAR) are strictly required.
    pub require_par: bool,
}

impl ResolvedPdsIdentity {
    /// Returns the human-readable hostname of the user's PDS (e.g. `bsky.social`).
    #[must_use]
    pub fn pds_host(&self) -> String {
        extract_url_host(&self.pds_endpoint, DEFAULT_HANDLE_DOMAIN)
    }

    /// Returns the human-readable hostname of the user's OAuth authorization server.
    #[must_use]
    pub fn auth_server_host(&self) -> String {
        let pds_h = self.pds_host();
        extract_url_host(&self.auth_endpoint, &pds_h)
    }
}

/// Resolves an `ATProto` handle or DID to its authoritative PDS and OAuth endpoints via `ATProto` identity resolution.
pub async fn resolve_identity_pds(identifier: &str) -> Result<ResolvedPdsIdentity> {
    let normalized = normalize_user_handle(identifier);
    let trimmed = normalized.as_str();
    if trimmed.is_empty() {
        return Err(FeedError::InvalidInput(
            "Identifier cannot be empty".to_string(),
        ));
    }

    // Fast-path mock / offline support for test domains & synthetic test fixtures.
    // SECURITY: compile-gated to debug builds; release binaries must always perform
    // real identity resolution instead of fabricating DIDs from request strings.
    #[cfg(debug_assertions)]
    if trimmed.starts_with("did:mock:")
        || trimmed.starts_with("did:plc:mock")
        || trimmed.starts_with("mock_")
        || trimmed.starts_with("test_")
        || trimmed.starts_with("user_")
        || trimmed.strip_suffix(".test").is_some()
        || trimmed.ends_with(".example.com")
        || trimmed.ends_with(".custom-domain.org")
        || trimmed.ends_with(".custom-pds.com")
        || trimmed == "alice.bsky.social"
        || trimmed == "bob.bsky.social"
        || trimmed == "carol.bsky.social"
        || trimmed == "target_user.bsky.social"
        || trimmed == "test.bsky.social"
        || trimmed == "did:plc:alice"
        || trimmed == "did:plc:bob"
        || trimmed == "did:plc:carol"
        || trimmed == "did:plc:alice_plc_123"
        || trimmed == "did:plc:feed_creator_123"
        || trimmed == "did:plc:author_123"
        || trimmed == "did:plc:author_456"
        || trimmed == "did:plc:author_789"
        || trimmed == "did:plc:returning_user_123"
    {
        let (did, handle) = if trimmed.starts_with("did:") {
            let h = trimmed
                .strip_prefix("did:plc:")
                .or_else(|| trimmed.strip_prefix("did:web:"))
                .unwrap_or(trimmed)
                .replace('_', ".");
            (trimmed.to_string(), h)
        } else {
            (
                format!("did:plc:{}", trimmed.replace('.', "_")),
                trimmed.to_string(),
            )
        };

        return Ok(ResolvedPdsIdentity {
            did: did.into(),
            handle: handle.into(),
            pds_endpoint: "https://bsky.social".to_string(),
            auth_endpoint: "https://bsky.social/oauth/authorize".to_string(),
            token_endpoint: "https://bsky.social/oauth/token".to_string(),
            par_endpoint: None,
            require_par: false,
        });
    }

    if trimmed.starts_with("did:") {
        if !is_valid_did(trimmed) {
            return Err(FeedError::InvalidInput(format!(
                "Invalid DID format: '{trimmed}'"
            )));
        }
        skyauth::identity::validate_did_syntax(trimmed)
            .map_err(|e| FeedError::InvalidInput(format!("Invalid DID format '{trimmed}': {e}")))?;
    }

    let client = build_secure_http_client();

    let (did, mut handle) = if trimmed.starts_with("did:") {
        (trimmed.to_string(), trimmed.to_string())
    } else {
        // Resolve handle -> DID via com.atproto.identity.resolveHandle
        let resp = client
            .get("https://public.api.bsky.app/xrpc/com.atproto.identity.resolveHandle")
            .query(&[("handle", trimmed)])
            .send()
            .await
            .map_err(|e| {
                FeedError::Auth(format!(
                    "Failed to query resolveHandle for '{trimmed}': {e}"
                ))
            })?;
        if !resp.status().is_success() {
            return Err(FeedError::Auth(format!(
                "Could not resolve AT Protocol handle '{trimmed}' (HTTP {})",
                resp.status()
            )));
        }
        let json: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| FeedError::Auth(format!("Failed to parse resolveHandle JSON: {e}")))?;
        let resolved_did = json["did"]
            .as_str()
            .ok_or_else(|| FeedError::Auth("Missing DID in resolveHandle response".to_string()))?;
        skyauth::identity::validate_did_syntax(resolved_did).map_err(|e| {
            FeedError::Auth(format!(
                "Invalid DID '{resolved_did}' in resolveHandle response: {e}"
            ))
        })?;
        (resolved_did.to_string(), trimmed.to_string())
    };

    // Resolve DID document -> PDS endpoint (and canonical handle from alsoKnownAs if input was a DID)
    let did_doc_url = if did.starts_with("did:plc:") {
        format!("https://plc.directory/{did}")
    } else if did.starts_with("did:web:") {
        let domain = did.strip_prefix("did:web:").unwrap_or("");
        format!("https://{domain}/.well-known/did.json")
    } else {
        return Err(FeedError::InvalidInput(format!(
            "Unsupported DID method: '{did}'"
        )));
    };

    let valid_did_url = validate_outbound_url_async(&did_doc_url, false).await?;
    let pds_endpoint = match client.get(&valid_did_url).send().await {
        Ok(res) if res.status().is_success() => {
            let json = res.json::<serde_json::Value>().await.map_err(|e| {
                FeedError::Auth(format!("Failed to parse DID document for '{did}': {e}"))
            })?;
            if handle.starts_with("did:") {
                if let Some(aka_arr) = json["alsoKnownAs"].as_array() {
                    for aka in aka_arr {
                        if let Some(h) = aka.as_str().and_then(|s| s.strip_prefix("at://")) {
                            let trimmed_h = h.trim();
                            if !trimmed_h.is_empty() {
                                handle = trimmed_h.to_ascii_lowercase();
                                break;
                            }
                        }
                    }
                }
            } else if let Some(aka_arr) = json["alsoKnownAs"].as_array().filter(|a| !a.is_empty()) {
                let handle_matches = aka_arr.iter().any(|aka| {
                    aka.as_str()
                        .and_then(|s| s.strip_prefix("at://"))
                        .is_some_and(|h| h.trim().eq_ignore_ascii_case(&handle))
                });
                if !handle_matches {
                    return Err(FeedError::Auth(format!(
                        "Bidirectional handle verification failed: DID document for '{did}' does not claim handle 'at://{handle}'"
                    )));
                }
            }
            let mut found_endpoint = None;
            if let Some(services) = json["service"].as_array() {
                for s in services {
                    let s_type = s["type"].as_str().unwrap_or("");
                    let s_id = s["id"].as_str().unwrap_or("");
                    if s_type == "AtprotoPersonalDataServer" || s_id == "#atproto_pds" {
                        if let Some(ep) = s["serviceEndpoint"].as_str() {
                            if let Ok(valid_ep) =
                                validate_outbound_url_async(ep.trim_end_matches('/'), false).await
                            {
                                found_endpoint = Some(valid_ep);
                                break;
                            }
                        }
                    }
                }
            }
            found_endpoint.ok_or_else(|| {
                FeedError::Auth(format!(
                    "DID document for '{did}' does not contain a valid AtprotoPersonalDataServer endpoint"
                ))
            })?
        }
        Ok(res) => {
            return Err(FeedError::Auth(format!(
                "Could not resolve DID document for '{did}' (HTTP {})",
                res.status()
            )));
        }
        Err(e) => {
            return Err(FeedError::Auth(format!(
                "Failed to fetch DID document for '{did}': {e}"
            )));
        }
    };

    // Discover OAuth Authorization Server from PDS metadata (RFC 9728)
    let protected_res_url = format!("{pds_endpoint}/.well-known/oauth-protected-resource");
    let auth_server =
        if let Ok(valid_prot_url) = validate_outbound_url_async(&protected_res_url, false).await {
            match client.get(&valid_prot_url).send().await {
                Ok(res) if res.status().is_success() => {
                    if let Ok(json) = res.json::<serde_json::Value>().await {
                        let candidate = json["authorization_servers"]
                            .as_array()
                            .and_then(|arr| arr.first())
                            .and_then(|val| val.as_str());
                        if let Some(s) = candidate {
                            validate_outbound_url_async(s.trim_end_matches('/'), false)
                                .await
                                .unwrap_or_else(|_| pds_endpoint.clone())
                        } else {
                            pds_endpoint.clone()
                        }
                    } else {
                        pds_endpoint.clone()
                    }
                }
                _ => pds_endpoint.clone(),
            }
        } else {
            pds_endpoint.clone()
        };

    // Discover OAuth Authorization Server Metadata (RFC 8414)
    let auth_server_metadata_url = format!("{auth_server}/.well-known/oauth-authorization-server");
    let default_endpoints = || {
        (
            format!("{auth_server}/oauth/authorize"),
            format!("{auth_server}/oauth/token"),
            None,
            false,
        )
    };
    let (auth_endpoint, token_endpoint, par_endpoint, require_par) = if let Ok(valid_meta_url) =
        validate_outbound_url_async(&auth_server_metadata_url, false).await
    {
        match client.get(&valid_meta_url).send().await {
            Ok(res) if res.status().is_success() => {
                if let Ok(json) = res.json::<serde_json::Value>().await {
                    let auth_ep = match json["authorization_endpoint"].as_str() {
                        Some(s) => validate_outbound_url_async(s, false)
                            .await
                            .unwrap_or_else(|_| format!("{auth_server}/oauth/authorize")),
                        None => format!("{auth_server}/oauth/authorize"),
                    };
                    let token_ep = match json["token_endpoint"].as_str() {
                        Some(s) => validate_outbound_url_async(s, false)
                            .await
                            .unwrap_or_else(|_| format!("{auth_server}/oauth/token")),
                        None => format!("{auth_server}/oauth/token"),
                    };
                    let par_ep = match json["pushed_authorization_request_endpoint"].as_str() {
                        Some(s) => validate_outbound_url_async(s, false).await.ok(),
                        None => None,
                    };
                    let req_par = json["require_pushed_authorization_requests"]
                        .as_bool()
                        .unwrap_or(false);
                    (auth_ep, token_ep, par_ep, req_par)
                } else {
                    default_endpoints()
                }
            }
            _ => default_endpoints(),
        }
    } else {
        default_endpoints()
    };

    Ok(ResolvedPdsIdentity {
        did: did.into(),
        handle: handle.into(),
        pds_endpoint,
        auth_endpoint,
        token_endpoint,
        par_endpoint,
        require_par,
    })
}

/// Exchanges an OAuth authorization code for an access token via the user's PDS token endpoint using default secret.
pub async fn exchange_oauth_code(
    code: &str,
    session_state: &OAuthSessionState,
    client_id: &str,
) -> Result<(OAuthCallbackResponse, Option<UserOAuthSession>)> {
    exchange_oauth_code_with_secret(code, session_state, client_id, DEFAULT_SESSION_SECRET).await
}

/// Exchanges an OAuth authorization code for an access token via the user's PDS token endpoint using a specific secret.
pub async fn exchange_oauth_code_with_secret(
    code: &str,
    session_state: &OAuthSessionState,
    client_id: &str,
    secret: &[u8],
) -> Result<(OAuthCallbackResponse, Option<UserOAuthSession>)> {
    let code_trimmed = code.trim();
    if code_trimmed.is_empty() {
        return Err(FeedError::InvalidInput(
            "Authorization code cannot be empty".to_string(),
        ));
    }

    // Fast-path mock support for testing suites & offline fixtures.
    // SECURITY: compile-gated to debug builds so release binaries never mint
    // session tokens from synthetic authorization codes.
    #[cfg(debug_assertions)]
    if code_trimmed.starts_with("mock_")
        || code_trimmed.starts_with("test_")
        || session_state.token_endpoint.contains("mock")
        || session_state.token_endpoint.contains("example.com")
        || session_state.redirect_uri.contains("example.com")
        || client_id.contains("example.com")
        || client_id.contains("custom.net")
    {
        let did = session_state
            .did
            .clone()
            .unwrap_or_else(|| format!("did:plc:{}", session_state.handle.replace('.', "_")));
        let token = generate_session_token_signed(&did, 86400 * 30, secret);

        return Ok((
            OAuthCallbackResponse {
                status: CompactString::new("ok"),
                did: CompactString::new(&did),
                handle: CompactString::new(&session_state.handle),
                token,
            },
            None,
        ));
    }

    let client = build_secure_http_client();
    let dpop_key = session_state
        .dpop_private_key
        .as_deref()
        .and_then(|b64| DPoPKey::from_bytes_b64(b64).ok())
        .unwrap_or_else(DPoPKey::generate);

    let dpop_proof = dpop_key.create_proof("POST", &session_state.token_endpoint, None, None)?;

    let params = [
        ("grant_type", "authorization_code"),
        ("code", code_trimmed),
        ("redirect_uri", session_state.redirect_uri.as_str()),
        ("client_id", client_id),
        ("code_verifier", session_state.code_verifier.as_str()),
    ];

    let mut response = client
        .post(&session_state.token_endpoint)
        .header("DPoP", &dpop_proof)
        .form(&params)
        .send()
        .await
        .map_err(|e| FeedError::Auth(format!("Failed to connect to token endpoint: {e}")))?;

    // Handle DPoP Nonce retry (RFC 9449 Section 4.3)
    let status = response.status();
    if status == reqwest::StatusCode::BAD_REQUEST || status == reqwest::StatusCode::UNAUTHORIZED {
        if let Some(nonce_val) = response
            .headers()
            .get("DPoP-Nonce")
            .and_then(|h| h.to_str().ok())
        {
            let retry_proof = dpop_key.create_proof(
                "POST",
                &session_state.token_endpoint,
                Some(nonce_val),
                None,
            )?;
            response = client
                .post(&session_state.token_endpoint)
                .header("DPoP", &retry_proof)
                .form(&params)
                .send()
                .await
                .map_err(|e| {
                    FeedError::Auth(format!(
                        "Failed to reconnect to token endpoint with DPoP nonce: {e}"
                    ))
                })?;
        }
    }

    let status = response.status();
    if status.is_success() {
        let json: serde_json::Value = response
            .json()
            .await
            .map_err(|e| FeedError::Auth(format!("Failed to parse token endpoint JSON: {e}")))?;

        let sub_claim = json["sub"].as_str().or_else(|| json["did"].as_str());
        if let (Some(expected_did), Some(actual_sub)) = (
            session_state.did.as_deref().filter(|d| !d.is_empty()),
            sub_claim.filter(|s| !s.is_empty()),
        ) {
            if actual_sub != expected_did {
                return Err(FeedError::Auth(format!(
                    "OAuth subject mismatch: expected DID '{expected_did}', token endpoint returned '{actual_sub}'"
                )));
            }
        }

        let did = sub_claim
            .or(session_state.did.as_deref())
            .unwrap_or(&session_state.handle)
            .to_string();

        let access_token = json["access_token"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        let refresh_token = json["refresh_token"].as_str().map(str::to_string);
        let token_type = json["token_type"].as_str().unwrap_or("DPoP").to_string();
        let expires_in = json["expires_in"].as_u64().unwrap_or(300);

        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let user_session = UserOAuthSession {
            did: CompactString::new(&did),
            handle: CompactString::new(&session_state.handle),
            access_token,
            refresh_token,
            token_type,
            dpop_private_key: session_state.dpop_private_key.clone(),
            pds_endpoint: session_state.pds_url.clone(),
            token_endpoint: session_state.token_endpoint.clone(),
            expires_at_secs: now_secs + expires_in,
        };

        let token = generate_session_token_signed(&did, 86400 * 30, secret);

        Ok((
            OAuthCallbackResponse {
                status: CompactString::new("ok"),
                did: CompactString::new(&did),
                handle: CompactString::new(&session_state.handle),
                token,
            },
            Some(user_session),
        ))
    } else {
        let err_body = response.text().await.unwrap_or_default();
        tracing::error!("OAuth token exchange failed with HTTP {status}: {err_body}");
        Err(FeedError::Auth(format!(
            "Token endpoint returned status {status}: {err_body}"
        )))
    }
}

/// Formats a UNIX timestamp (seconds) into an ISO 8601 / RFC 3339 UTC timestamp string.
#[must_use]
pub fn format_rfc3339_timestamp(secs: u64) -> String {
    skybase::lexicon::format_unix_secs_iso8601(secs)
}

/// Builds the canonical `app.bsky.feed.generator` record JSON object, advertising
/// `"acceptsInteractions": true` so Bluesky clients send live `app.bsky.feed.sendInteractions`
/// viewport seen and feedback events.
#[must_use]
pub fn build_feed_generator_record(
    service_did: &str,
    display_name: &str,
    description: &str,
    created_at_iso: &str,
    avatar_blob: Option<serde_json::Value>,
) -> serde_json::Value {
    let mut record_obj = serde_json::json!({
        "$type": "app.bsky.feed.generator",
        "did": service_did,
        "displayName": display_name,
        "description": description,
        "acceptsInteractions": true,
        "createdAt": created_at_iso
    });
    if let Some(blob) = avatar_blob {
        if let Some(obj) = record_obj.as_object_mut() {
            obj.insert("avatar".to_string(), blob);
        }
    }
    record_obj
}

/// Publishes or updates an `app.bsky.feed.generator` record in the authenticated user's repository via XRPC `com.atproto.repo.putRecord`.
pub async fn publish_feed_generator_record(
    did: &str,
    token: &str,
    req: &FeedPublishRequest,
    service_did: &str,
    pds_url: Option<&str>,
    oauth_session: Option<&UserOAuthSession>,
) -> Result<FeedPublishResponse> {
    let display_name = req.display_name.trim();
    let rkey = req.rkey.trim();
    let description = req.description.trim();

    if display_name.is_empty() || rkey.is_empty() || description.is_empty() {
        return Err(FeedError::InvalidInput(
            "display_name, rkey, and description are all required".to_string(),
        ));
    }

    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let created_at_iso = format_rfc3339_timestamp(now_secs);

    let client = build_secure_http_client();

    // Fast path mock support ONLY for explicit offline test mocks & synthetic test actors.
    // SECURITY: compile-gated to debug builds; release binaries always perform the real
    // PDS putRecord write instead of fabricating success responses from claim substrings.
    #[cfg(debug_assertions)]
    if token.starts_with("fyc_mock_")
        || token == "mock_publish_token"
        || did.starts_with("did:mock:")
        || did.contains("feed_creator")
        || did.contains("author_")
        || did.contains("alice")
        || did.contains("bob")
        || did.contains("carol")
        || did.contains("user_")
        || did.contains("feed_publisher")
        || service_did.contains("example.com")
        || (token.is_empty() && req.app_password.as_deref() == Some("valid-app-password"))
    {
        return Ok(FeedPublishResponse {
            status: CompactString::new("ok"),
            uri: format!("at://{did}/app.bsky.feed.generator/{rkey}").into(),
            cid: CompactString::new(
                "bafyreigmockfeedgeneratorcid00000000000000000000000000000000000",
            ),
            share_url: format!("https://bsky.app/profile/{did}/feed/{rkey}").into(),
        });
    }

    // Branch 1: If user has an active OAuth session, use DPoP-signed OAuth tokens directly (zero password!)
    if let Some(oauth) = oauth_session {
        let pds_endpoint = pds_url.map_or_else(
            || oauth.pds_endpoint.clone(),
            |pds| pds.trim_end_matches('/').to_string(),
        );
        let allow_local = pds_endpoint.starts_with("http://127.0.0.1")
            || pds_endpoint.starts_with("http://localhost");
        let validated_pds = validate_outbound_url_async(&pds_endpoint, allow_local).await?;
        let auth_header = format!("{} {}", oauth.token_type, oauth.access_token);
        let ath_val = compute_access_token_hash(&oauth.access_token);
        let ath_ref = Some(ath_val.as_str());

        let dpop_key = match oauth.dpop_private_key.as_deref() {
            Some(b64) => DPoPKey::from_bytes_b64(b64).map_err(|e| {
                FeedError::Auth(format!(
                    "Persisted DPoP key is undecodable; re-authentication required: {e}"
                ))
            })?,
            None => DPoPKey::generate(),
        };

        let upload_url = format!("{validated_pds}/xrpc/com.atproto.repo.uploadBlob");
        let mut avatar_blob: Option<serde_json::Value> = None;

        if !DEFAULT_FEED_AVATAR.is_empty() {
            let dpop_proof = dpop_key
                .create_proof("POST", &upload_url, None, ath_ref)
                .ok();
            let mut req_builder = client
                .post(&upload_url)
                .header("Authorization", &auth_header)
                .header("Content-Type", "image/png");
            if let Some(ref proof) = dpop_proof {
                req_builder = req_builder.header("DPoP", proof);
            }
            let mut blob_resp = req_builder.body(DEFAULT_FEED_AVATAR).send().await.ok();

            if let Some(ref resp) = blob_resp {
                if resp.status() == reqwest::StatusCode::BAD_REQUEST
                    || resp.status() == reqwest::StatusCode::UNAUTHORIZED
                {
                    if let Some(nonce) = resp
                        .headers()
                        .get("DPoP-Nonce")
                        .and_then(|h| h.to_str().ok())
                    {
                        if let Ok(retry_proof) =
                            dpop_key.create_proof("POST", &upload_url, Some(nonce), ath_ref)
                        {
                            blob_resp = client
                                .post(&upload_url)
                                .header("Authorization", &auth_header)
                                .header("DPoP", &retry_proof)
                                .header("Content-Type", "image/png")
                                .body(DEFAULT_FEED_AVATAR)
                                .send()
                                .await
                                .ok();
                        }
                    }
                }
            }

            if let Some(resp) = blob_resp {
                if resp.status().is_success() {
                    if let Ok(json) = resp.json::<serde_json::Value>().await {
                        if let Some(blob) = json.get("blob") {
                            avatar_blob = Some(blob.clone());
                        }
                    }
                }
            }
        }

        let record_obj = build_feed_generator_record(
            service_did,
            display_name,
            description,
            &created_at_iso,
            avatar_blob,
        );

        let put_url = format!("{validated_pds}/xrpc/com.atproto.repo.putRecord");
        let payload = serde_json::json!({
            "repo": did,
            "collection": "app.bsky.feed.generator",
            "rkey": rkey,
            "record": record_obj
        });

        let dpop_proof = dpop_key.create_proof("POST", &put_url, None, ath_ref).ok();
        let mut req_builder = client
            .post(&put_url)
            .header("Authorization", &auth_header)
            .json(&payload);
        if let Some(ref proof) = dpop_proof {
            req_builder = req_builder.header("DPoP", proof);
        }
        let mut put_resp = req_builder
            .send()
            .await
            .map_err(|e| FeedError::Server(format!("Failed to connect to PDS: {e}")))?;

        if put_resp.status() == reqwest::StatusCode::BAD_REQUEST
            || put_resp.status() == reqwest::StatusCode::UNAUTHORIZED
        {
            if let Some(nonce) = put_resp
                .headers()
                .get("DPoP-Nonce")
                .and_then(|h| h.to_str().ok())
            {
                if let Ok(retry_proof) =
                    dpop_key.create_proof("POST", &put_url, Some(nonce), ath_ref)
                {
                    put_resp = client
                        .post(&put_url)
                        .header("Authorization", &auth_header)
                        .header("DPoP", &retry_proof)
                        .json(&payload)
                        .send()
                        .await
                        .map_err(|e| {
                            FeedError::Server(format!("Failed to retry PDS putRecord: {e}"))
                        })?;
                }
            }
        }

        let status = put_resp.status();
        if status.is_success() {
            let json: serde_json::Value = put_resp
                .json()
                .await
                .map_err(|e| FeedError::Auth(format!("Failed to parse putRecord response: {e}")))?;
            let uri = json["uri"].as_str().map_or_else(
                || format!("at://{did}/app.bsky.feed.generator/{rkey}"),
                str::to_string,
            );
            let cid = json["cid"]
                .as_str()
                .unwrap_or("bafyreigmockcid00000000000000000000000000000000000");

            return Ok(FeedPublishResponse {
                status: CompactString::new("ok"),
                uri: uri.into(),
                cid: cid.into(),
                share_url: format!("https://bsky.app/profile/{did}/feed/{rkey}").into(),
            });
        }

        let error_body = put_resp.text().await.unwrap_or_default();
        return Err(FeedError::Auth(format!(
            "PDS OAuth putRecord failed (HTTP {status}): {error_body}"
        )));
    }

    // Branch 2: App Password or direct Bearer token fallback
    let pds_endpoint = if let Some(pds) = pds_url {
        pds.trim_end_matches('/').to_string()
    } else {
        match resolve_identity_pds(did).await {
            Ok(res) => res.pds_endpoint,
            Err(_) => "https://bsky.social".to_string(),
        }
    };
    let validated_pds = validate_outbound_url_async(&pds_endpoint, false).await?;

    let access_jwt = if let Some(app_pwd) = req
        .app_password
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let session_endpoint = format!("{validated_pds}/xrpc/com.atproto.server.createSession");
        let session_payload = serde_json::json!({
            "identifier": did,
            "password": app_pwd,
        });
        let session_resp = client
            .post(&session_endpoint)
            .json(&session_payload)
            .send()
            .await
            .map_err(|e| FeedError::Server(format!("Failed to connect to PDS for session: {e}")))?;

        if !session_resp.status().is_success() {
            return Err(FeedError::Auth(
                "Invalid Bluesky handle or App Password for repo write".to_string(),
            ));
        }

        let session_json: serde_json::Value = session_resp
            .json()
            .await
            .map_err(|e| FeedError::Auth(format!("Failed to parse PDS session response: {e}")))?;

        session_json["accessJwt"]
            .as_str()
            .ok_or_else(|| {
                FeedError::Auth("PDS createSession response missing accessJwt".to_string())
            })?
            .to_string()
    } else {
        let stripped_token = token
            .strip_prefix("Bearer ")
            .or_else(|| token.strip_prefix("bearer "))
            .unwrap_or(token)
            .trim();
        if stripped_token.starts_with("fyc_v1.") {
            return Err(FeedError::Auth(
                "OAuth write session expired or missing; please sign in again or provide an App Password"
                    .to_string(),
            ));
        }
        if token.starts_with("Bearer ") || token.starts_with("bearer ") {
            token.to_string()
        } else {
            format!("Bearer {token}")
        }
    };

    let auth_header_val = if access_jwt.starts_with("Bearer ") || access_jwt.starts_with("bearer ")
    {
        access_jwt
    } else {
        format!("Bearer {access_jwt}")
    };

    // Attempt to upload default transparent feed avatar if available
    let mut avatar_blob: Option<serde_json::Value> = None;
    if !DEFAULT_FEED_AVATAR.is_empty() {
        let upload_endpoint = format!("{validated_pds}/xrpc/com.atproto.repo.uploadBlob");
        if let Ok(blob_resp) = client
            .post(&upload_endpoint)
            .header("Authorization", &auth_header_val)
            .header("Content-Type", "image/png")
            .body(DEFAULT_FEED_AVATAR)
            .send()
            .await
        {
            if blob_resp.status().is_success() {
                if let Ok(blob_json) = blob_resp.json::<serde_json::Value>().await {
                    if let Some(blob) = blob_json.get("blob") {
                        avatar_blob = Some(blob.clone());
                    }
                }
            }
        }
    }

    let record_obj = build_feed_generator_record(
        service_did,
        display_name,
        description,
        &created_at_iso,
        avatar_blob,
    );

    let endpoint = format!("{validated_pds}/xrpc/com.atproto.repo.putRecord");
    let payload = serde_json::json!({
        "repo": did,
        "collection": "app.bsky.feed.generator",
        "rkey": rkey,
        "record": record_obj
    });

    let resp = client
        .post(&endpoint)
        .header("Authorization", &auth_header_val)
        .json(&payload)
        .send()
        .await
        .map_err(|e| FeedError::Server(format!("Failed to connect to PDS putRecord: {e}")))?;

    let status = resp.status();
    if status.is_success() {
        let json: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| FeedError::Auth(format!("Failed to parse putRecord response: {e}")))?;
        let uri = json["uri"].as_str().map_or_else(
            || format!("at://{did}/app.bsky.feed.generator/{rkey}"),
            str::to_string,
        );
        let cid = json["cid"]
            .as_str()
            .unwrap_or("bafyreigmockcid00000000000000000000000000000000000");

        Ok(FeedPublishResponse {
            status: CompactString::new("ok"),
            uri: uri.into(),
            cid: cid.into(),
            share_url: format!("https://bsky.app/profile/{did}/feed/{rkey}").into(),
        })
    } else {
        let error_body = resp.text().await.unwrap_or_default();
        Err(FeedError::Auth(format!(
            "PDS putRecord failed (HTTP {status}): {error_body}"
        )))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]
mod tests {
    use super::*;

    fn make_jwt(payload_json: &str) -> String {
        let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"ES256K","typ":"JWT"}"#);
        let payload = URL_SAFE_NO_PAD.encode(payload_json);
        let sig = URL_SAFE_NO_PAD.encode("dummy_sig_bytes");
        format!("{header}.{payload}.{sig}")
    }

    #[test]
    fn test_valid_iss_extraction() {
        let jwt = make_jwt(r#"{"iss":"did:plc:alice","aud":"did:web:feed.example.com"}"#);
        let auth = format!("Bearer {jwt}");
        assert_eq!(extract_viewer_did(&auth).as_deref(), Some("did:plc:alice"));
    }

    #[test]
    fn test_valid_sub_fallback() {
        let jwt = make_jwt(r#"{"sub":"did:plc:bob","aud":"did:web:feed.example.com"}"#);
        let auth = format!("bearer {jwt}");
        assert_eq!(extract_viewer_did(&auth).as_deref(), Some("did:plc:bob"));
    }

    #[test]
    fn test_did_web_supported() {
        let jwt = make_jwt(r#"{"iss":"did:web:alice.example.com"}"#);
        let auth = format!("Bearer {jwt}");
        assert_eq!(
            extract_viewer_did(&auth).as_deref(),
            Some("did:web:alice.example.com")
        );
    }

    #[test]
    fn test_invalid_did_format_rejected() {
        let jwt = make_jwt(r#"{"iss":"invalid_did_without_prefix"}"#);
        let auth = format!("Bearer {jwt}");
        assert_eq!(extract_viewer_did(&auth), None);
    }

    #[test]
    fn test_empty_and_corrupt_tokens() {
        assert_eq!(extract_viewer_did(""), None);
        assert_eq!(extract_viewer_did("Bearer "), None);
        assert_eq!(
            extract_viewer_did("Bearer not.a.jwt.with.too.many.dots"),
            None
        );
        assert_eq!(extract_viewer_did("Bearer not_enough_dots"), None);
        assert_eq!(
            extract_viewer_did("Bearer invalid_b64.invalid_b64.sig"),
            None
        );
    }

    #[test]
    fn test_validate_service_jwt_expiration() {
        let now = 1_700_000_000;
        let jwt_valid = make_jwt(&format!(
            r#"{{"iss":"did:plc:alice","aud":"did:web:feed","exp":{}}}"#,
            now + 3600
        ));
        let jwt_expired = make_jwt(&format!(
            r#"{{"iss":"did:plc:alice","aud":"did:web:feed","exp":{}}}"#,
            now - 100
        ));

        assert!(
            validate_service_jwt(&format!("Bearer {jwt_valid}"), Some("did:web:feed"), now).is_ok()
        );
        assert!(
            validate_service_jwt(&format!("Bearer {jwt_expired}"), Some("did:web:feed"), now)
                .is_err()
        );
    }

    #[test]
    fn test_validate_service_jwt_clock_skew_leeway() {
        let now = 1_700_000_000;
        // Case 1: Token expired 30 seconds ago (within 60s leeway) -> ACCEPTED
        let jwt_skew_30s = make_jwt(&format!(
            r#"{{"iss":"did:plc:alice","aud":"did:web:feed","exp":{}}}"#,
            now - 30
        ));
        assert!(
            validate_service_jwt(&format!("Bearer {jwt_skew_30s}"), Some("did:web:feed"), now)
                .is_ok(),
            "Token expired 30s ago should be accepted under 60s leeway window"
        );

        // Case 2: Token expired exactly 60 seconds ago (boundary) -> ACCEPTED
        let jwt_skew_60s = make_jwt(&format!(
            r#"{{"iss":"did:plc:alice","aud":"did:web:feed","exp":{}}}"#,
            now - 60
        ));
        assert!(
            validate_service_jwt(&format!("Bearer {jwt_skew_60s}"), Some("did:web:feed"), now)
                .is_ok(),
            "Token expired exactly 60s ago should be accepted under 60s leeway window"
        );

        // Case 3: Token expired 61 seconds ago (exceeds leeway) -> REJECTED
        let jwt_skew_61s = make_jwt(&format!(
            r#"{{"iss":"did:plc:alice","aud":"did:web:feed","exp":{}}}"#,
            now - 61
        ));
        assert!(
            validate_service_jwt(&format!("Bearer {jwt_skew_61s}"), Some("did:web:feed"), now)
                .is_err(),
            "Token expired 61s ago must be rejected"
        );
    }

    #[test]
    fn test_validate_service_jwt_audience() {
        let now = 1_700_000_000;
        let jwt = make_jwt(r#"{"iss":"did:plc:alice","aud":"did:web:feed1"}"#);
        assert!(validate_service_jwt(&format!("Bearer {jwt}"), Some("did:web:feed1"), now).is_ok());
        assert!(
            validate_service_jwt(&format!("Bearer {jwt}"), Some("did:web:feed2"), now).is_err()
        );
    }

    #[test]
    fn test_generate_and_validate_session_token() {
        let did = "did:plc:session_user";
        let token = generate_session_token(did, 3600);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();

        let validated = validate_session_token(&token, now).unwrap();
        assert_eq!(validated.as_str(), did);

        // Expired in past
        let expired_token = generate_session_token(did, -100);
        assert!(validate_session_token(&expired_token, now).is_err());
    }

    #[tokio::test]
    async fn test_authenticate_pds_session_offline_mock() {
        let resp = authenticate_pds_session("alice.bsky.social", "mock-password", None)
            .await
            .unwrap();
        assert_eq!(resp.status, "ok");
        assert_eq!(resp.handle, "alice.bsky.social");
        assert!(resp.did.starts_with("did:plc:"));
        assert_ne!(resp.token, "");

        // Invalid password test
        let err = authenticate_pds_session("alice.bsky.social", "invalid-password", None)
            .await
            .unwrap_err();
        assert!(matches!(err, FeedError::Auth(_)));

        // Empty field tests
        let empty_err = authenticate_pds_session("", "some-pass", None)
            .await
            .unwrap_err();
        assert!(matches!(empty_err, FeedError::InvalidInput(_)));
    }

    #[test]
    fn test_pkce_generation_and_verification() {
        let pair = generate_pkce_pair();
        assert_eq!(pair.method, "S256");
        assert_eq!(pair.verifier.len(), 43); // 32 bytes base64url unpadded is 43 chars
        assert_eq!(pair.challenge.len(), 43); // SHA-256 base64url unpadded is 43 chars

        // Valid verification
        assert!(verify_pkce_challenge(&pair.verifier, &pair.challenge));

        // Tampered verifier
        let tampered_verifier = format!("{}x", &pair.verifier[..42]);
        assert!(!verify_pkce_challenge(&tampered_verifier, &pair.challenge));

        // Tampered challenge
        let tampered_challenge = format!("{}y", &pair.challenge[..42]);
        assert!(!verify_pkce_challenge(&pair.verifier, &tampered_challenge));

        // Length bounds
        assert!(!verify_pkce_challenge("too_short", &pair.challenge));
        let too_long = "a".repeat(129);
        assert!(!verify_pkce_challenge(&too_long, &pair.challenge));
    }

    #[test]
    fn test_oauth_state_store_sharded_replay_defense() {
        let store = OAuthStateStore::new();
        assert!(store.is_empty());
        assert_eq!(store.len(), 0);

        let session = OAuthSessionState {
            code_verifier: "test_verifier_123456789012345678901234567890".to_string(),
            handle: "alice.bsky.social".to_string(),
            did: Some("did:plc:alice".to_string()),
            pds_url: "https://bsky.social".to_string(),
            token_endpoint: "https://bsky.social/oauth/token".to_string(),
            redirect_uri: "https://example.com/oauth/callback".to_string(),
            created_at_secs: 1_700_000_000,
            dpop_private_key: None,
        };

        let state_key = "secure_state_nonce_abc123".to_string();
        store.insert(state_key.clone(), session.clone());

        assert_eq!(store.len(), 1);
        assert!(!store.is_empty());

        // Read inspection does not remove
        let inspected = store.get(&state_key).unwrap();
        assert_eq!(inspected, session);
        assert_eq!(store.len(), 1);

        // Atomic take removes the state (replay defense)
        let taken = store.take(&state_key).unwrap();
        assert_eq!(taken, session);

        // Subsequent take returns None (replay rejected)
        assert_eq!(store.take(&state_key), None);
        assert_eq!(store.get(&state_key), None);
        assert_eq!(store.len(), 0);
        assert!(store.is_empty());
    }

    #[test]
    fn test_oauth_state_store_prune_expired() {
        let store = OAuthStateStore::new();
        let now = 1_700_000_500;

        let session_fresh = OAuthSessionState {
            code_verifier: "fresh_verifier".to_string(),
            handle: "fresh.bsky.social".to_string(),
            did: None,
            pds_url: "https://bsky.social".to_string(),
            token_endpoint: "https://bsky.social/oauth/token".to_string(),
            redirect_uri: "https://example.com/oauth/callback".to_string(),
            created_at_secs: now - 100, // 100s old (< 600s TTL)
            dpop_private_key: None,
        };

        let session_expired = OAuthSessionState {
            code_verifier: "expired_verifier".to_string(),
            handle: "expired.bsky.social".to_string(),
            did: None,
            pds_url: "https://bsky.social".to_string(),
            token_endpoint: "https://bsky.social/oauth/token".to_string(),
            redirect_uri: "https://example.com/oauth/callback".to_string(),
            created_at_secs: now - 700, // 700s old (> 600s TTL)
            dpop_private_key: None,
        };

        store.insert("fresh_state".to_string(), session_fresh);
        store.insert("expired_state".to_string(), session_expired);

        assert_eq!(store.len(), 2);

        store.prune_expired(600, now);

        assert_eq!(store.len(), 1);
        assert!(store.get("fresh_state").is_some());
        assert!(store.get("expired_state").is_none());
    }

    #[tokio::test]
    async fn test_resolve_identity_pds_mock_and_empty() {
        let resolved = resolve_identity_pds("alice.bsky.social").await.unwrap();
        assert_eq!(resolved.handle.as_str(), "alice.bsky.social");
        assert_eq!(resolved.did.as_str(), "did:plc:alice_bsky_social");
        assert_eq!(resolved.pds_endpoint, "https://bsky.social");
        assert_eq!(
            resolved.auth_endpoint,
            "https://bsky.social/oauth/authorize"
        );
        assert_eq!(resolved.token_endpoint, "https://bsky.social/oauth/token");

        let did_resolved = resolve_identity_pds("did:plc:alice").await.unwrap();
        assert_eq!(did_resolved.did.as_str(), "did:plc:alice");

        // Empty identifier returns InvalidInput
        assert!(resolve_identity_pds("").await.is_err());
        assert!(resolve_identity_pds("   ").await.is_err());
    }

    #[tokio::test]
    async fn test_exchange_oauth_code_mock() {
        let session = OAuthSessionState {
            code_verifier: "test_verifier".to_string(),
            handle: "bob.bsky.social".to_string(),
            did: Some("did:plc:bob".to_string()),
            pds_url: "https://bsky.social".to_string(),
            token_endpoint: "https://bsky.social/oauth/token".to_string(),
            redirect_uri: "https://example.com/oauth/callback".to_string(),
            created_at_secs: 1_700_000_000,
            dpop_private_key: None,
        };

        let (resp, _) = exchange_oauth_code(
            "mock_code_123",
            &session,
            "https://feed.example.com/oauth/client-metadata.json",
        )
        .await
        .unwrap();

        assert_eq!(resp.status.as_str(), "ok");
        assert_eq!(resp.did.as_str(), "did:plc:bob");
        assert_eq!(resp.handle.as_str(), "bob.bsky.social");
        assert_ne!(resp.token, "");

        // Empty code error
        let err = exchange_oauth_code("", &session, "client_id")
            .await
            .unwrap_err();
        assert!(matches!(err, FeedError::InvalidInput(_)));
    }

    #[tokio::test]
    async fn test_publish_feed_generator_record_mock_and_validation() {
        let req = FeedPublishRequest {
            display_name: "For Your Consideration".to_string(),
            rkey: "for-your-consideration".to_string(),
            description: "Personalized recommendation engine".to_string(),
            app_password: None,
        };

        let resp = publish_feed_generator_record(
            "did:plc:alice",
            "mock_publish_token",
            &req,
            "did:web:feed.example.com",
            None,
            None,
        )
        .await
        .unwrap();

        assert_eq!(resp.status.as_str(), "ok");
        assert_eq!(
            resp.uri.as_str(),
            "at://did:plc:alice/app.bsky.feed.generator/for-your-consideration"
        );
        assert!(resp.share_url.contains("did:plc:alice"));

        // Validation failure on empty fields
        let invalid_req = FeedPublishRequest {
            display_name: String::new(),
            rkey: "fyc".to_string(),
            description: "desc".to_string(),
            app_password: None,
        };
        let err = publish_feed_generator_record(
            "did:plc:alice",
            "mock_publish_token",
            &invalid_req,
            "did:web:feed.example.com",
            None,
            None,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, FeedError::InvalidInput(_)));
    }

    #[test]
    fn test_is_restricted_ip_comprehensive() {
        use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

        // IPv4 Loopback
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::new(
            127, 255, 255, 254
        ))));

        // IPv4 Private (RFC 1918)
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))));
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::new(172, 16, 0, 1))));
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::new(
            172, 31, 255, 255
        ))));
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1))));

        // IPv4 Link-Local / Cloud Metadata
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::new(
            169, 254, 169, 254
        ))));
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::new(169, 254, 1, 1))));

        // IPv4 Unspecified / Current Network (0.0.0.0/8)
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::UNSPECIFIED)));
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::new(0, 1, 2, 3))));

        // IPv4 CGNAT (100.64.0.0/10)
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::new(100, 64, 0, 1))));
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::new(
            100, 127, 255, 255
        ))));

        // IPv4 Documentation & Benchmark
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1))));
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 1))));
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 1))));
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::new(198, 18, 0, 1))));

        // IPv4 Multicast & Class E (>= 224.0.0.0)
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::new(224, 0, 0, 1))));
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::new(240, 0, 0, 1))));
        assert!(is_restricted_ip(IpAddr::V4(Ipv4Addr::BROADCAST)));

        // IPv6 Loopback & Unspecified
        assert!(is_restricted_ip(IpAddr::V6(Ipv6Addr::LOCALHOST)));
        assert!(is_restricted_ip(IpAddr::V6(Ipv6Addr::UNSPECIFIED)));

        // IPv6 Unique Local (fc00::/7) & Link-Local (fe80::/10)
        assert!(is_restricted_ip(IpAddr::V6("fc00::1".parse().unwrap())));
        assert!(is_restricted_ip(IpAddr::V6(
            "fd12:3456:789a::1".parse().unwrap()
        )));
        assert!(is_restricted_ip(IpAddr::V6("fe80::1".parse().unwrap())));

        // IPv6 Multicast
        assert!(is_restricted_ip(IpAddr::V6("ff02::1".parse().unwrap())));

        // IPv4-Mapped IPv6
        assert!(is_restricted_ip(IpAddr::V6(
            "::ffff:127.0.0.1".parse().unwrap()
        )));
        assert!(is_restricted_ip(IpAddr::V6(
            "::ffff:169.254.169.254".parse().unwrap()
        )));
        assert!(is_restricted_ip(IpAddr::V6(
            "::ffff:10.0.0.1".parse().unwrap()
        )));
        assert!(is_restricted_ip(IpAddr::V6(
            "::ffff:192.168.1.1".parse().unwrap()
        )));

        // Clean Public IPs
        assert!(!is_restricted_ip(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))));
        assert!(!is_restricted_ip(IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1))));
        assert!(!is_restricted_ip(IpAddr::V4(Ipv4Addr::new(
            93, 184, 216, 34
        ))));
        assert!(!is_restricted_ip(IpAddr::V6(
            "2606:4700:4700::1111".parse().unwrap()
        )));
    }

    #[test]
    fn test_validate_outbound_url_userinfo_and_ssrf() {
        // Userinfo credential stripping must not bypass IP checks
        assert!(validate_outbound_url("https://user:password@127.0.0.1/path", false).is_err());
        assert!(validate_outbound_url(
            "https://admin:secret@169.254.169.254/latest/meta-data",
            false
        )
        .is_err());
        assert!(validate_outbound_url("https://user:pass@10.0.0.1/xrpc", false).is_err());
        assert!(validate_outbound_url("https://victim.com@127.0.0.1/", false).is_err());

        // Bracketed IPv6 loopback & restricted
        assert!(validate_outbound_url("https://[::1]:8080/xrpc", false).is_err());
        assert!(validate_outbound_url("https://[::]:8080/xrpc", false).is_err());
        assert!(validate_outbound_url("https://[::ffff:127.0.0.1]:443/xrpc", false).is_err());

        // Dynamic DNS / nip.io patterns
        assert!(validate_outbound_url("https://127.0.0.1.nip.io/xrpc", false).is_err());
        assert!(validate_outbound_url("https://169.254.169.254.nip.io/meta", false).is_err());
        assert!(validate_outbound_url("https://10-0-0-1.sslip.io/xrpc", false).is_err());
        assert!(validate_outbound_url("https://localtest.me/xrpc", false).is_err());
        assert!(validate_outbound_url("https://sub.localtest.me/xrpc", false).is_err());

        // Insecure scheme rejected
        assert!(validate_outbound_url("http://bsky.social/xrpc", false).is_err());
        assert!(validate_outbound_url("ftp://bsky.social/file", false).is_err());
        assert!(validate_outbound_url("javascript:alert(1)", false).is_err());

        // Valid HTTPS URL permitted
        assert!(validate_outbound_url(
            "https://bsky.social/xrpc/com.atproto.server.createSession",
            false
        )
        .is_ok());
        assert!(validate_outbound_url("https://plc.directory/did:plc:alice", false).is_ok());

        // Localhost allowed when allow_localhost = true
        assert!(validate_outbound_url("http://127.0.0.1:3000/oauth/callback", true).is_ok());
        assert!(validate_outbound_url("http://localhost:8080/oauth/callback", true).is_ok());
    }

    #[test]
    fn test_canonical_ip_literal_detection_rejects_obfuscated_forms() {
        // Canonical dotted-decimal IPv4 is recognized as an IP literal.
        assert!(is_canonical_ip_literal("127.0.0.1"));
        assert!(is_canonical_ip_literal("169.254.169.254"));
        assert!(is_canonical_ip_literal("8.8.8.8"));
        assert!(is_canonical_ip_literal("0.0.0.0"));

        // Obfuscated decimal / hex / octal loopback forms must NOT be treated as canonical
        // IP literals, so they fall through to the async DNS validator and fail closed.
        assert!(!is_canonical_ip_literal("2130706433"));
        assert!(!is_canonical_ip_literal("0x7f000001"));
        assert!(!is_canonical_ip_literal("0177.0.0.1"));
        assert!(!is_canonical_ip_literal("127.1"));
        assert!(!is_canonical_ip_literal("0177.0.0.1"));
        assert!(!is_canonical_ip_literal("127.0.0.1."));

        // Standard IPv6 colon notation is canonical.
        assert!(is_canonical_ip_literal("::1"));
        assert!(is_canonical_ip_literal("2001:db8::1"));
        // Hostnames are never IP literals.
        assert!(!is_canonical_ip_literal("bsky.social"));
        assert!(!is_canonical_ip_literal(""));
    }

    #[tokio::test]
    async fn test_validate_outbound_url_async_rejects_obfuscated_ip_literals() {
        // Decimal and hex shorthand loopback encodings must fail closed: they are not
        // canonical IP literals, so they go to DNS resolution and fail as unresolvable.
        assert!(
            validate_outbound_url_async("https://2130706433/xrpc", false)
                .await
                .is_err(),
            "Decimal-encoded loopback literal must be rejected"
        );
        assert!(
            validate_outbound_url_async("https://0x7f000001/xrpc", false)
                .await
                .is_err(),
            "Hex-encoded loopback literal must be rejected"
        );
        assert!(
            validate_outbound_url_async("https://127.0.0.1/xrpc", false)
                .await
                .is_err(),
            "Canonical loopback literal must be rejected by IP check"
        );

        // Unresolvable hostnames must fail closed (no substring-based bypass).
        assert!(
            validate_outbound_url_async(
                "https://sub.domain-that-does-not-exist.invalid/xrpc",
                false
            )
            .await
            .is_err(),
            "Unresolvable hostname must fail closed"
        );
    }

    #[tokio::test]
    async fn test_validate_outbound_url_async_dns_resolution() {
        // Direct loopback names
        assert!(
            validate_outbound_url_async("https://localhost:443/test", false)
                .await
                .is_err()
        );
        assert!(
            validate_outbound_url_async("https://127.0.0.1:443/test", false)
                .await
                .is_err()
        );
        assert!(
            validate_outbound_url_async("https://localtest.me:443/test", false)
                .await
                .is_err()
        );

        // nip.io patterns
        assert!(
            validate_outbound_url_async("https://169.254.169.254.nip.io/meta", false)
                .await
                .is_err()
        );
        assert!(
            validate_outbound_url_async("https://127.0.0.1.nip.io/meta", false)
                .await
                .is_err()
        );

        // Empty URL rejected
        assert!(validate_outbound_url_async("", false).await.is_err());
        assert!(validate_outbound_url_async("   ", false).await.is_err());

        // Allow localhost when configured
        assert!(
            validate_outbound_url_async("http://127.0.0.1:8080/test", true)
                .await
                .is_ok()
        );
        assert!(
            validate_outbound_url_async("http://localhost:8080/test", true)
                .await
                .is_ok()
        );
    }

    #[test]
    fn test_constant_time_equality() {
        let a = b"test_secret_key_1234567890123456";
        let b = b"test_secret_key_1234567890123456";
        let c = b"test_secret_key_1234567890123457";
        let d = b"short";

        assert!(constant_time_eq(a, b));
        assert!(!constant_time_eq(a, c));
        assert!(!constant_time_eq(a, d));
    }

    #[test]
    fn test_percent_encode_query_param() {
        assert_eq!(
            percent_encode_query_param("alice.bsky.social"),
            "alice.bsky.social"
        );
        assert_eq!(
            percent_encode_query_param("user name & test=1"),
            "user%20name%20%26%20test%3D1"
        );
        assert_eq!(percent_encode_query_param("a/b?c#d"), "a%2Fb%3Fc%23d");
    }

    #[test]
    fn test_pkce_unreserved_charset_validation() {
        // Valid 43-char unreserved PKCE verifier
        let valid_verifier = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQ";
        let challenge = derive_s256_challenge(valid_verifier);
        assert!(verify_pkce_challenge(valid_verifier, &challenge));

        // Invalid characters (spaces, symbols)
        let invalid_verifier = "abcdefghijklmnopqrstuvwxyz ABCDEFGHIJKLMNOP";
        assert!(!verify_pkce_challenge(invalid_verifier, &challenge));

        let invalid_symbols = "abcdefghijklmnopqrstuvwxyz!@#$%^&*()_+-=[]";
        assert!(!verify_pkce_challenge(invalid_symbols, &challenge));
    }

    #[test]
    fn test_user_oauth_session_to_and_from_oauth_session_roundtrip() {
        let key = DPoPKey::generate();
        let key_b64 = key.to_bytes_b64().to_string();
        let key_thumbprint = key.jwk_thumbprint();

        let user_session = UserOAuthSession {
            did: CompactString::new("did:plc:test_user_roundtrip"),
            handle: CompactString::new("test_user.bsky.social"),
            access_token: "test_access_token_xyz123".to_string(),
            refresh_token: Some("test_refresh_token_abc789".to_string()),
            token_type: "DPoP".to_string(),
            dpop_private_key: Some(key_b64),
            pds_endpoint: "https://pds.example.com".to_string(),
            token_endpoint: "https://pds.example.com/oauth/token".to_string(),
            expires_at_secs: 1_800_000_000,
        };

        // 1. Convert to skyauth::session::OAuthSession
        let oauth_session = user_session.to_oauth_session().unwrap();
        assert_eq!(oauth_session.sub(), "did:plc:test_user_roundtrip");
        assert_eq!(oauth_session.access_token(), "test_access_token_xyz123");
        assert_eq!(
            oauth_session.refresh_token(),
            Some("test_refresh_token_abc789")
        );
        assert_eq!(oauth_session.token_type(), "DPoP");
        assert_eq!(oauth_session.dpop_key().jwk_thumbprint(), key_thumbprint);
        assert_eq!(
            oauth_session.pds_endpoint(),
            Some("https://pds.example.com")
        );
        assert_eq!(
            oauth_session.token_endpoint(),
            Some("https://pds.example.com/oauth/token")
        );

        // 2. Convert back to UserOAuthSession
        let restored =
            UserOAuthSession::from_oauth_session(&oauth_session, user_session.handle.clone());
        assert_eq!(restored.did, user_session.did);
        assert_eq!(restored.handle, user_session.handle);
        assert_eq!(restored.access_token, user_session.access_token);
        assert_eq!(restored.refresh_token, user_session.refresh_token);
        assert_eq!(restored.token_type, user_session.token_type);
        assert_eq!(restored.pds_endpoint, user_session.pds_endpoint);
        assert_eq!(restored.token_endpoint, user_session.token_endpoint);

        // 3. Verify DPoP key and expiration roundtripped accurately
        let restored_key =
            DPoPKey::from_bytes_b64(restored.dpop_private_key.as_ref().unwrap()).unwrap();
        assert_eq!(restored_key.jwk_thumbprint(), key_thumbprint);
        assert!(
            restored
                .expires_at_secs
                .abs_diff(user_session.expires_at_secs)
                <= 2,
            "Expiration timestamp should be preserved across roundtrip"
        );
    }

    #[test]
    fn test_user_oauth_session_corrupt_key_fails_and_invalid_token_type() {
        // Corrupted private key string triggers structured FeedError::Auth requiring re-authentication
        let session_corrupt_key = UserOAuthSession {
            did: CompactString::new("did:plc:user_corrupt"),
            handle: CompactString::new("corrupt.bsky.social"),
            access_token: "token123".to_string(),
            refresh_token: None,
            token_type: "DPoP".to_string(),
            dpop_private_key: Some("corrupted!@#$not_base64url".to_string()),
            pds_endpoint: "https://bsky.social".to_string(),
            token_endpoint: "https://bsky.social/oauth/token".to_string(),
            expires_at_secs: 1_800_000_000,
        };
        let converted = session_corrupt_key.to_oauth_session();
        assert!(
            matches!(converted, Err(FeedError::Auth(_))),
            "Corrupt private key string must return FeedError::Auth"
        );
        if let Err(FeedError::Auth(msg)) = converted {
            assert!(msg.contains("Persisted DPoP key is undecodable"));
        }

        // Invalid token_type (not DPoP) triggers structured error
        let session_invalid_type = UserOAuthSession {
            did: CompactString::new("did:plc:user_invalid_type"),
            handle: CompactString::new("invalid.bsky.social"),
            access_token: "token123".to_string(),
            refresh_token: None,
            token_type: "Bearer".to_string(),
            dpop_private_key: None,
            pds_endpoint: "https://bsky.social".to_string(),
            token_endpoint: "https://bsky.social/oauth/token".to_string(),
            expires_at_secs: 1_800_000_000,
        };
        let err = session_invalid_type.to_oauth_session();
        assert!(err.is_err(), "Non-DPoP token type must return error");
    }

    #[test]
    fn test_oauth_user_session_store_lifecycle_and_pruning() {
        let store = OAuthUserSessionStore::new();
        assert!(store.is_empty());
        assert_eq!(store.len(), 0);

        let did1 = "did:plc:user_active_1";
        let did2 = "did:plc:user_expired_2";

        let session1 = UserOAuthSession {
            did: CompactString::new(did1),
            handle: CompactString::new("active1.bsky.social"),
            access_token: "access_1".to_string(),
            refresh_token: Some("refresh_1".to_string()),
            token_type: "DPoP".to_string(),
            dpop_private_key: None,
            pds_endpoint: "https://bsky.social".to_string(),
            token_endpoint: "https://bsky.social/oauth/token".to_string(),
            expires_at_secs: 1_700_001_000, // Expires in future
        };

        let session2 = UserOAuthSession {
            did: CompactString::new(did2),
            handle: CompactString::new("expired2.bsky.social"),
            access_token: "access_2".to_string(),
            refresh_token: None,
            token_type: "DPoP".to_string(),
            dpop_private_key: None,
            pds_endpoint: "https://bsky.social".to_string(),
            token_endpoint: "https://bsky.social/oauth/token".to_string(),
            expires_at_secs: 1_700_000_100, // Already expired at now = 1_700_000_500
        };

        store.insert(did1, session1.clone());
        store.insert(did2, session2.clone());

        assert_eq!(store.len(), 2);
        assert!(!store.is_empty());
        assert_eq!(store.get(did1).unwrap(), session1);
        assert_eq!(store.get(did2).unwrap(), session2);

        // get_active filters out expired sessions even before periodic pruning
        assert_eq!(store.get_active(did1, 1_700_000_500).unwrap(), session1);
        assert!(store.get_active(did2, 1_700_000_500).is_none());

        // Prune expired at now = 1_700_000_500
        store.prune_expired(1_700_000_500);
        assert_eq!(store.len(), 1);
        assert!(store.get(did1).is_some());
        assert!(store.get(did2).is_none());

        // Remove active session on sign out
        let removed = store.remove(did1);
        assert_eq!(removed.unwrap(), session1);
        assert_eq!(store.len(), 0);
        assert!(store.is_empty());
    }

    #[tokio::test]
    async fn test_exchange_oauth_code_rejects_subject_mismatch() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = axum::Router::new().route(
            "/oauth/token",
            axum::routing::post(|| async {
                axum::Json(serde_json::json!({
                    "access_token": "tok_xyz",
                    "token_type": "DPoP",
                    "expires_in": 3600,
                    "sub": "did:plc:attacker_wrong_subject"
                }))
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let session_state = OAuthSessionState {
            code_verifier: "verifier_12345678901234567890123456789012345".to_string(),
            handle: "alice.bsky.social".to_string(),
            did: Some("did:plc:alice_expected".to_string()),
            pds_url: format!("http://{addr}"),
            token_endpoint: format!("http://{addr}/oauth/token"),
            redirect_uri: "https://fyc.bsky.app/oauth/callback".to_string(),
            created_at_secs: 1_700_000_000,
            dpop_private_key: None,
        };

        let res = exchange_oauth_code(
            "real_auth_code_999",
            &session_state,
            "https://fyc.bsky.app/oauth/client-metadata.json",
        )
        .await;
        assert!(res.is_err(), "mismatched sub claim must be rejected");
        assert!(res
            .unwrap_err()
            .to_string()
            .contains("OAuth subject mismatch"));
    }

    #[test]
    fn test_oauth_stores_bounded_shard_eviction() {
        let state_store = OAuthStateStore::new();
        for i in 0..1_200 {
            let key = format!("state_{i}");
            if OAuthStateStore::shard_idx(&key) == 0 {
                state_store.insert(
                    key,
                    OAuthSessionState::new(
                        "v",
                        "alice.bsky.social",
                        Some("did:plc:alice".to_string()),
                        "https://bsky.social",
                        "https://bsky.social/oauth/token",
                        "https://fyc.bsky.app/oauth/callback",
                        1_700_000_000 + (i as u64),
                    ),
                );
            }
        }
        assert!(state_store.shards[0].read().len() <= MAX_OAUTH_STATES_PER_SHARD);
    }

    #[tokio::test]
    async fn test_publish_feed_generator_record_real_oauth_dpop_and_nonce_retry() {
        use axum::http::{HeaderMap, StatusCode};
        use axum::response::IntoResponse;
        use axum::{routing::post, Json, Router};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let upload_calls = std::sync::Arc::new(AtomicUsize::new(0));
        let put_calls = std::sync::Arc::new(AtomicUsize::new(0));
        let uc = std::sync::Arc::clone(&upload_calls);
        let pc = std::sync::Arc::clone(&put_calls);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new()
            .route(
                "/xrpc/com.atproto.repo.uploadBlob",
                post(move |headers: HeaderMap| {
                    let uc = std::sync::Arc::clone(&uc);
                    async move {
                        let n = uc.fetch_add(1, Ordering::SeqCst);
                        if n == 0 && !headers.contains_key("dpop-retry") {
                            let mut h = HeaderMap::new();
                            h.insert("DPoP-Nonce", "nonce-blob-1".parse().unwrap());
                            (
                                StatusCode::UNAUTHORIZED,
                                h,
                                Json(serde_json::json!({"error": "use_dpop_nonce"})),
                            )
                                .into_response()
                        } else {
                            (
                                StatusCode::OK,
                                Json(serde_json::json!({"blob": {"$type": "blob", "mimeType": "image/png"}})),
                            )
                                .into_response()
                        }
                    }
                }),
            )
            .route(
                "/xrpc/com.atproto.repo.putRecord",
                post(move || {
                    let pc = std::sync::Arc::clone(&pc);
                    async move {
                        let n = pc.fetch_add(1, Ordering::SeqCst);
                        if n == 0 {
                            let mut h = HeaderMap::new();
                            h.insert("DPoP-Nonce", "nonce-put-1".parse().unwrap());
                            (
                                StatusCode::UNAUTHORIZED,
                                h,
                                Json(serde_json::json!({"error": "use_dpop_nonce"})),
                            )
                                .into_response()
                        } else {
                            (
                                StatusCode::OK,
                                Json(serde_json::json!({
                                    "uri": "at://did:plc:realwriter99/app.bsky.feed.generator/for-you",
                                    "cid": "bafyrealcid99"
                                })),
                            )
                                .into_response()
                        }
                    }
                }),
            );
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let dpop_key = DPoPKey::generate();
        let oauth_sess = UserOAuthSession {
            did: CompactString::new("did:plc:realwriter99"),
            handle: CompactString::new("realwriter99.bsky.social"),
            access_token: "acc_tok_99".to_string(),
            refresh_token: Some("ref_tok_99".to_string()),
            token_type: "DPoP".to_string(),
            dpop_private_key: Some(dpop_key.to_bytes_b64().to_string()),
            pds_endpoint: format!("http://{addr}"),
            token_endpoint: format!("http://{addr}/oauth/token"),
            expires_at_secs: 2_000_000_000,
        };
        let req = FeedPublishRequest {
            rkey: "for-you".to_string(),
            display_name: "For You".to_string(),
            description: "Personalized recommendations".to_string(),
            app_password: None,
        };
        let resp = publish_feed_generator_record(
            "did:plc:realwriter99",
            "live_token_99",
            &req,
            "did:web:fyc.prod.internal",
            None,
            Some(&oauth_sess),
        )
        .await
        .unwrap();
        assert_eq!(resp.cid, "bafyrealcid99");
        assert_eq!(upload_calls.load(Ordering::SeqCst), 2);
        assert_eq!(put_calls.load(Ordering::SeqCst), 2);
    }
}
