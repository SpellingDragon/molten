//! Shared HTTP authentication helper and SSH public-key challenge-response router.
//!
//! Local loopback traffic accepts either an SSH-issued Bearer token or the
//! local static gateway key; non-local traffic (non-loopback bind host,
//! `auth.require_ssh_auth = true`, non-loopback peer IP, or non-loopback
//! proxy-forwarded client IP) strictly requires an SSH-issued Bearer token.

use std::convert::Infallible;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{ConnectInfo, FromRequestParts, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{get, post};
use molten_core::ssh_auth::{
    AuthDecision, SSH_CHALLENGE_PATH, SSH_VERIFY_PATH, SSH_WHOAMI_PATH, SshAuthVerifier,
    SshVerifyRequest,
};
use molten_core::store::is_loopback_host;
use serde_json::{Value, json};
use subtle::ConstantTimeEq;

const MAX_AUTH_BODY_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy)]
pub struct MaybePeerIp(pub Option<IpAddr>);

#[axum::async_trait]
impl<S: Send + Sync> FromRequestParts<S> for MaybePeerIp {
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let ip = parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|ci| ci.0.ip());
        Ok(Self(ip))
    }
}

pub fn is_loopback_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => {
            v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
    }
}

pub fn extract_auth_token(headers: &HeaderMap) -> Option<&str> {
    if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
        let trimmed = auth.trim_start();
        if let Some(prefix) = trimmed.get(..7)
            && prefix.eq_ignore_ascii_case("bearer ")
        {
            let tok = trimmed[7..].trim();
            if !tok.is_empty() {
                return Some(tok);
            }
        }
    }
    if let Some(xkey) = headers.get("x-api-key").and_then(|v| v.to_str().ok()) {
        let trimmed = xkey.trim();
        if !trimmed.is_empty() {
            return Some(trimmed);
        }
    }
    None
}

fn forwarded_value_is_non_local(raw: &str) -> bool {
    let trimmed = raw.trim().trim_matches('"');
    if trimmed.is_empty() {
        return false;
    }
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
        return !is_loopback_ip(ip);
    }
    let host = if let Some(bracketed) = trimmed.strip_prefix('[') {
        bracketed.split(']').next().unwrap_or("")
    } else if trimmed.matches(':').count() == 1 {
        trimmed.split(':').next().unwrap_or("")
    } else {
        trimmed
    };
    if let Ok(ip) = host.parse::<IpAddr>() {
        return !is_loopback_ip(ip);
    }
    !host.is_empty() && !is_loopback_host(Some(host))
}

/// Returns true when the incoming request originates from a non-loopback peer
/// or carries proxy forwarding headers indicating a non-loopback client.
///
/// Forwarding headers can only escalate auth strictness (require SSH); they
/// never downgrade a non-loopback peer to loopback.
pub fn request_is_non_local(headers: &HeaderMap, peer_ip: Option<IpAddr>) -> bool {
    if peer_ip.is_some_and(|ip| !is_loopback_ip(ip)) {
        return true;
    }
    if let Some(xff) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok())
        && xff.split(',').any(forwarded_value_is_non_local)
    {
        return true;
    }
    if let Some(real_ip) = headers.get("x-real-ip").and_then(|v| v.to_str().ok())
        && forwarded_value_is_non_local(real_ip)
    {
        return true;
    }
    if let Some(fwd) = headers.get("forwarded").and_then(|v| v.to_str().ok()) {
        for part in fwd.split([',', ';']) {
            let trimmed = part.trim();
            if trimmed.len() > 4
                && trimmed[..4].eq_ignore_ascii_case("for=")
                && forwarded_value_is_non_local(&trimmed[4..])
            {
                return true;
            }
        }
    }
    false
}

pub fn authorize_request(
    verifier: Option<&SshAuthVerifier>,
    static_key: &str,
    headers: &HeaderMap,
    peer_ip: Option<IpAddr>,
) -> AuthDecision {
    let token = extract_auth_token(headers);
    let non_local = request_is_non_local(headers, peer_ip);
    if let Some(verifier) = verifier {
        return verifier.authorize_token(token, non_local);
    }
    if non_local {
        return AuthDecision::Unauthorized("ssh authentication required for non-local access");
    }
    if let Some(tok) = token
        && !static_key.is_empty()
        && tok.len() == static_key.len()
        && bool::from(tok.as_bytes().ct_eq(static_key.as_bytes()))
    {
        return AuthDecision::OkLocalKey;
    }
    AuthDecision::Unauthorized("unauthorized")
}

fn json_response(status: StatusCode, value: Value) -> Response {
    let bytes = serde_json::to_vec(&value).unwrap_or_else(|_| b"{}".to_vec());
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .header("content-length", bytes.len())
        .body(Body::from(bytes))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

pub fn auth_router(verifier: Arc<SshAuthVerifier>) -> Router {
    Router::new()
        .route(SSH_CHALLENGE_PATH, post(handle_ssh_challenge))
        .route(SSH_VERIFY_PATH, post(handle_ssh_verify))
        .route(SSH_WHOAMI_PATH, get(handle_whoami))
        .with_state(verifier)
}

async fn handle_ssh_challenge(State(verifier): State<Arc<SshAuthVerifier>>) -> Response {
    let challenge = verifier.issue_challenge();
    json_response(
        StatusCode::OK,
        serde_json::to_value(challenge).unwrap_or_else(|_| json!({})),
    )
}

async fn handle_ssh_verify(State(verifier): State<Arc<SshAuthVerifier>>, body: Body) -> Response {
    let bytes = match to_bytes(body, MAX_AUTH_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return json_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                json!({ "error": "SSH auth request body too large" }),
            );
        }
    };
    let req: SshVerifyRequest = match serde_json::from_slice(&bytes) {
        Ok(req) => req,
        Err(err) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({ "error": format!("invalid SSH auth verify payload: {err}") }),
            );
        }
    };
    match verifier.verify_challenge(req).await {
        Ok(token_resp) => json_response(
            StatusCode::OK,
            serde_json::to_value(token_resp).unwrap_or_else(|_| json!({})),
        ),
        Err(err) => json_response(StatusCode::UNAUTHORIZED, json!({ "error": err })),
    }
}

async fn handle_whoami(
    State(verifier): State<Arc<SshAuthVerifier>>,
    MaybePeerIp(peer_ip): MaybePeerIp,
    headers: HeaderMap,
) -> Response {
    let non_local = request_is_non_local(&headers, peer_ip);
    match verifier.authorize_token(extract_auth_token(&headers), non_local) {
        AuthDecision::OkSsh(info) => json_response(
            StatusCode::OK,
            json!({
                "ok": true,
                "mode": "ssh",
                "fingerprint": info.fingerprint,
                "label": info.label,
                "issuedAtMs": info.issued_at_ms,
                "expiresAtMs": info.expires_at_ms,
                "sshRequiredForNonLocal": true,
                "enforceSshAlways": verifier.enforce_ssh_always(),
            }),
        ),
        AuthDecision::OkLocalKey => json_response(
            StatusCode::OK,
            json!({
                "ok": true,
                "mode": "local-key",
                "sshRequiredForNonLocal": true,
                "enforceSshAlways": verifier.enforce_ssh_always(),
            }),
        ),
        AuthDecision::Unauthorized(reason) => {
            json_response(StatusCode::UNAUTHORIZED, json!({ "error": reason }))
        }
    }
}
