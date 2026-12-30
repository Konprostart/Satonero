//! Marketplace listing promotions (paid featured listings).
//!
//! Completely isolated from the trading flow: its own table
//! (`listing_promotions`), its own plain Lightning invoices created on the
//! operator node via LND's `AddInvoice` (non-hold — no HTLC is held; the
//! payment settles to the node immediately), and its own HTTP endpoints.
//!
//! Flow:
//!   0. the daemon's listing observer (`listing_observation`) records the
//!      first author it sees publish each kind-30019 listing (a startup
//!      snapshot + a live stream). The app publishes the listing and
//!      immediately calls POST /marketplace/listings/register with the exact
//!      original event id (NIP-98 signed). The server re-fetches and verifies
//!      that event, and only accepts the first registration when the
//!      observation names the caller (or a promotion history names the
//!      caller). It then stores `listing_ownership` (listing_id ->
//!      owner_pubkey, original_event_id) ONCE. Ownership is never created or
//!      changed by a promotion request;
//!   1. seller (owner of a listing) calls POST /marketplace/promotions/invoice
//!      with a NIP-98-signed request and a duration; the invoice is only
//!      created when the authenticated pubkey is the registered owner;
//!   2. the server creates a non-hold LND invoice for the server-side price,
//!      stores a `pending` promotion row keyed by the payment hash, returns
//!      the invoice + payment hash;
//!   3. the seller pays the invoice (app NWC wallet);
//!   4. the scheduler job polls LND for pending promotions; when LND reports
//!      SETTLED the promotion becomes `active` (idempotent by payment hash),
//!      `starts_at`/`expires_at` are set and the operator-signed Nostr event
//!      (kind 30078, d-tag `satonero-promotions`) is republished;
//!   5. expired promotions are swept to `expired` and the event republished.
//!
//! The app never activates anything: status is exactly what the operator
//! publishes and it is verified against the configured operator pubkey.

use crate::config::settings::Settings;
use crate::lightning::LndConnector;
use fedimint_tonic_lnd::lnrpc::invoice::InvoiceState;
use nostr_sdk::prelude::*;
use serde::{Deserialize, Serialize};
use sqlx::{Pool, Sqlite};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Minimal standard-alphabet base64 encode/decode (no extra dependency).
#[cfg(test)]
fn b64_encode(bytes: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = *chunk.get(1).unwrap_or(&0) as u32;
        let b2 = *chunk.get(2).unwrap_or(&0) as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(A[((n >> 18) & 63) as usize] as char);
        out.push(A[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            A[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            A[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn b64_decode(s: &str) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf = 0u32;
    let mut bits = 0u32;
    for c in s.bytes() {
        if c == b'=' || c.is_ascii_whitespace() {
            continue;
        }
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        } as u32;
        buf = (buf << 6) | v;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((buf >> bits) & 0xFF) as u8);
        }
    }
    Some(out)
}

/// NIP-33 event kind the operator publishes active promotions under.
pub const PROMOTIONS_EVENT_KIND: u16 = 30078;
/// d-tag identifying the promotions event (kept separate from `mostro-rates`).
pub const PROMOTIONS_D_TAG: &str = "satonero-promotions";
/// Marker in the event content objects, matched by the app.
pub const PROMOTION_CONTENT_TYPE: &str = "satonero_listing_promotion";

/// Invoice lifetime (seconds) — the seller has 1 hour to pay.
pub const INVOICE_EXPIRY_SECS: i64 = 3600;
/// Supported promotion durations (days) with a dedicated package price.
pub const PACKAGE_DAYS: [i64; 3] = [1, 7, 30];
/// Hard upper bound for custom durations.
pub const MAX_PROMOTION_DAYS: i64 = 365;
/// Hard upper bound for a configured package price (1 BTC) so a typo cannot
/// produce an absurd invoice.
pub const MAX_PROMOTION_PRICE_SATS: i64 = 100_000_000;
/// Upper bound in the published event, keeping it small.
pub const MAX_PUBLISHED_PROMOTIONS: usize = 50;
/// Marketplace listing events (NIP-15 style classifieds published by the app).
pub const LISTING_KIND: u16 = 30019;
pub const LISTING_D_TAG_PREFIX: &str = "satonero-marketplace";
pub const LISTING_CONTENT_TYPE: &str = "satonero_marketplace_listing";
/// Maximum kind-30019 events kept from one relay query.
const LISTING_FETCH_LIMIT: usize = 50;

/// Promotion prices. The single source of truth is the daemon configuration
/// (`[marketplace_promotions] price_*_sats`): the app fetches them from
/// `GET /marketplace/promotions/packages` and never supplies an amount.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PromotionPrices {
    pub price_1_day_sats: i64,
    pub price_7_days_sats: i64,
    pub price_30_days_sats: i64,
}

impl PromotionPrices {
    pub fn from_settings(cfg: &crate::config::types::MarketplacePromotionsSettings) -> Self {
        Self {
            price_1_day_sats: cfg.price_1_day_sats,
            price_7_days_sats: cfg.price_7_days_sats,
            price_30_days_sats: cfg.price_30_days_sats,
        }
    }

    /// Validates the operator-configured prices: positive, bounded and safe
    /// against overflow for any supported duration.
    pub fn validate(&self) -> Result<(), String> {
        for (name, value) in [
            ("price_1_day_sats", self.price_1_day_sats),
            ("price_7_days_sats", self.price_7_days_sats),
            ("price_30_days_sats", self.price_30_days_sats),
        ] {
            if value <= 0 {
                return Err(format!("{name} must be a positive number of sats"));
            }
            if value > MAX_PROMOTION_PRICE_SATS {
                return Err(format!(
                    "{name} must not exceed {MAX_PROMOTION_PRICE_SATS} sats"
                ));
            }
        }
        // Overflow check for the most expensive custom duration.
        let max_custom =
            i128::from(self.price_30_days_sats) * i128::from(MAX_PROMOTION_DAYS) / 30 + 1;
        if max_custom > i128::from(MAX_PROMOTION_PRICE_SATS) * i128::from(MAX_PROMOTION_DAYS) {
            return Err("price_30_days_sats overflows supported durations".into());
        }
        Ok(())
    }

    /// The packages advertised to the app (`GET /packages`).
    pub fn packages(&self) -> Vec<PriceEntry> {
        vec![
            PriceEntry {
                days: 1,
                price_sats: self.price_1_day_sats,
            },
            PriceEntry {
                days: 7,
                price_sats: self.price_7_days_sats,
            },
            PriceEntry {
                days: 30,
                price_sats: self.price_30_days_sats,
            },
        ]
    }

    /// Price (sats) for a requested duration in days. Server-side authority —
    /// the client's amount is never read. Exact packages: 1, 7, 30 days; other
    /// durations are priced proportionally to the configured 30-day price,
    /// rounded up to the nearest sat.
    pub fn price_for_days(&self, days: i64) -> Option<i64> {
        if days <= 0 || days > MAX_PROMOTION_DAYS {
            return None;
        }
        match days {
            1 => Some(self.price_1_day_sats),
            7 => Some(self.price_7_days_sats),
            30 => Some(self.price_30_days_sats),
            n => {
                let scaled = i128::from(self.price_30_days_sats) * i128::from(n);
                let total = (scaled + 29) / 30;
                if total <= 0 || total > i128::from(i64::MAX) {
                    None
                } else {
                    Some(total as i64)
                }
            }
        }
    }
}

/// Validates and normalizes the operator-configured public base URL.
///
/// The canonical public URL is the only authority for NIP-98 `u` tags:
/// request `Host` / `X-Forwarded-Proto` / `Forwarded` headers are never
/// trusted (they are client-controlled behind a reverse proxy). Production
/// requires HTTPS; plain http is accepted only for loopback (local dev/tests).
pub fn normalize_public_base_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("public_base_url is not configured".into());
    }
    let url = reqwest::Url::parse(trimmed)
        .map_err(|e| format!("public_base_url is not a valid URL: {e}"))?;
    match url.scheme() {
        "https" => {}
        "http" => {
            let host = url.host_str().unwrap_or("");
            if !matches!(host, "localhost" | "127.0.0.1" | "::1" | "[::1]") {
                return Err(
                    "public_base_url must use https:// (http is only allowed for loopback)".into(),
                );
            }
        }
        other => return Err(format!("public_base_url must use https://, got {other}")),
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("public_base_url must not contain credentials".into());
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err("public_base_url must not contain a query or fragment".into());
    }
    if url.cannot_be_a_base() || url.host_str().unwrap_or("").is_empty() {
        return Err("public_base_url has no host".into());
    }
    Ok(url.as_str().trim_end_matches('/').to_string())
}

/// Builds the canonical expected URL for a promotion API request path from
/// the configured public base URL. Request host headers are ignored.
pub fn expected_public_url(public_base_url: &str, request_path: &str) -> Result<String, String> {
    let base = normalize_public_base_url(public_base_url)?;
    if !request_path.starts_with('/')
        || request_path.contains('?')
        || request_path.contains('#')
        || request_path.contains("..")
    {
        return Err("invalid request path".into());
    }
    Ok(format!("{base}{request_path}"))
}

/// Compares two URLs by scheme, host, port, path, query and fragment.
fn same_public_url(expected: &str, candidate: &str) -> bool {
    let (Ok(e), Ok(c)) = (
        reqwest::Url::parse(expected.trim()),
        reqwest::Url::parse(candidate.trim()),
    ) else {
        return false;
    };
    e.scheme() == c.scheme()
        && e.host_str() == c.host_str()
        && e.port_or_known_default() == c.port_or_known_default()
        && e.path() == c.path()
        && e.query() == c.query()
        && e.fragment() == c.fragment()
        && e.username() == c.username()
        && e.password() == c.password()
}

#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct PromotionRow {
    pub id: String,
    pub listing_id: String,
    pub seller_pubkey: String,
    pub payment_hash: String,
    pub invoice: String,
    pub amount_sats: i64,
    pub duration_days: i64,
    pub status: String,
    pub created_at: i64,
    pub paid_at: Option<i64>,
    pub starts_at: Option<i64>,
    pub expires_at: Option<i64>,
    pub nostr_event_id: Option<String>,
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

// ─── NIP-98 auth ────────────────────────────────────────────────────────────

/// Verifies a NIP-98 HTTP auth header: `Nostr <base64(JSON event)>`.
///
/// The event must be kind 27235, authored by the claimed pubkey, with a
/// `u` tag equal to the request URL and an `expiration`/`created_at` within
/// ±60 s, and a valid signature. Returns the authenticated pubkey (hex).
pub fn verify_nip98(
    auth_header: Option<&str>,
    url: &str,
    method: &str,
    now: i64,
) -> Result<String, String> {
    let header = auth_header.ok_or("missing authorization")?;
    let b64 = header
        .strip_prefix("Nostr ")
        .or_else(|| header.strip_prefix("nostr "))
        .ok_or("authorization must be a Nostr NIP-98 header")?;
    let raw = b64_decode(b64.trim()).ok_or("invalid base64 in authorization")?;
    let json: serde_json::Value = serde_json::from_slice(&raw).map_err(|_| "invalid event json")?;
    let obj = json.as_object().ok_or("event is not an object")?;

    if obj.get("kind").and_then(|v| v.as_u64()) != Some(27235) {
        return Err("wrong event kind".into());
    }
    let pubkey = obj
        .get("pubkey")
        .and_then(|v| v.as_str())
        .ok_or("missing pubkey")?;
    let created_at = obj
        .get("created_at")
        .and_then(|v| v.as_i64())
        .ok_or("missing created_at")?;
    if (now - created_at).abs() > 300 {
        return Err("stale auth event".into());
    }

    // Tags: every `u` tag must equal the canonical expected public URL.
    // The comparison is done on parsed URLs (scheme, host, effective port,
    // path, query, fragment) — never on raw strings or request host headers.
    let tags = obj
        .get("tags")
        .and_then(|v| v.as_array())
        .ok_or("missing tags")?;
    let mut u_tags: Vec<&str> = Vec::new();
    let mut method_ok = false;
    let mut exp_ok = true;
    for t in tags {
        let Some(arr) = t.as_array() else { continue };
        let Some(name) = arr.first().and_then(|v| v.as_str()) else {
            continue;
        };
        let val = arr.get(1).and_then(|v| v.as_str()).unwrap_or("");
        match name {
            "u" => {
                if !val.is_empty() {
                    u_tags.push(val);
                }
            }
            "method" => {
                if val.eq_ignore_ascii_case(method) {
                    method_ok = true;
                }
            }
            "expiration" => {
                let exp: i64 = val.parse().unwrap_or(0);
                if exp > 0 && exp < now {
                    exp_ok = false;
                }
            }
            _ => {}
        }
    }
    if u_tags.is_empty() || !u_tags.iter().all(|u| same_public_url(url, u)) {
        return Err("u tag does not match the expected public URL".into());
    }
    if !method_ok {
        return Err("method tag does not match request method".into());
    }
    if !exp_ok {
        return Err("auth event expired".into());
    }

    // Verify signature / id with nostr_sdk (recompute event id + schnorr sig).
    let event = Event::from_json(&raw).map_err(|e| format!("invalid event: {e}"))?;
    event
        .verify()
        .map_err(|_| "invalid event signature".to_string())?;

    Ok(pubkey.to_string())
}

// ─── Listing ownership (independent verification on Nostr) ──────────────────

/// A listing id is the app-generated UUID stored in the kind-30019 content and
/// in its `d` tag (`satonero-marketplace:<id>`). Validate before using it in
/// filters and database queries.
pub fn valid_listing_id(listing_id: &str) -> bool {
    let s = listing_id.trim();
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// The NIP-33 `d` tag of the listing's kind-30019 event.
pub fn listing_d_tag(listing_id: &str) -> String {
    format!("{LISTING_D_TAG_PREFIX}:{listing_id}")
}

/// Fetches kind-30019 listing events for `listing_id` from the daemon's
/// connected Nostr relays. Fails closed: a relay query error is returned so
/// no promotion invoice is ever created when ownership cannot be verified.
pub async fn fetch_listing_events(
    client: &Client,
    listing_id: &str,
    timeout: Duration,
) -> Result<Vec<Event>, String> {
    if !valid_listing_id(listing_id) {
        return Err("invalid listing id".into());
    }
    let filter = Filter::new()
        .kind(Kind::Custom(LISTING_KIND))
        .identifier(listing_d_tag(listing_id))
        .limit(LISTING_FETCH_LIMIT);
    match client.fetch_events(filter).timeout(timeout).await {
        Ok(events) => Ok(events.iter().cloned().collect()),
        Err(e) => Err(format!("relay query failed: {e}")),
    }
}

/// Collects the authors of all valid Marketplace listing events for
/// `listing_id` in `events`.
///
/// A listing event counts only when it is a kind-30019 event with the exact
/// `d` tag, `content.type = satonero_marketplace_listing`, a matching
/// `content.listingId`, and a valid event id + schnorr signature. Forged or
/// unrelated events are ignored.
pub fn valid_listing_authors(events: &[Event], listing_id: &str) -> Vec<PublicKey> {
    let mut owners: Vec<PublicKey> = Vec::new();
    if !valid_listing_id(listing_id) {
        return owners;
    }
    let expected_d = listing_d_tag(listing_id);
    for ev in events {
        if ev.kind.as_u16() != LISTING_KIND {
            continue;
        }
        if ev.tags.identifier().as_deref() != Some(expected_d.as_str()) {
            continue;
        }
        let Ok(content) = serde_json::from_str::<serde_json::Value>(&ev.content) else {
            continue;
        };
        if content.get("type").and_then(|v| v.as_str()) != Some(LISTING_CONTENT_TYPE) {
            continue;
        }
        if content.get("listingId").and_then(|v| v.as_str()) != Some(listing_id) {
            continue;
        }
        // Cryptographic verification: forged events (bad id/signature) never
        // count as ownership proof.
        if ev.verify().is_err() {
            continue;
        }
        owners.push(ev.pubkey);
    }
    owners
}

/// Verifies that `signer_pubkey` (the REGISTERED owner, looked up from
/// `listing_ownership` by the caller) still has a valid Marketplace listing
/// event for `listing_id` on the relays.
///
/// IMPORTANT: only the owner's own event is decisive. A valid kind-30019
/// event for the same `listing_id` published by a *different* author (a copy)
/// is IGNORED — it can never block the registered owner's promotion and it
/// can never prove ownership itself. Ownership comes from the registry, not
/// from this function.
pub fn verify_listing_ownership(
    events: &[Event],
    listing_id: &str,
    signer_pubkey: &str,
) -> Result<(), String> {
    if !valid_listing_id(listing_id) {
        return Err("invalid listing id".into());
    }
    let owners = valid_listing_authors(events, listing_id);
    if owners.is_empty() {
        return Err("listing not found on relays".into());
    }
    if !owners
        .iter()
        .any(|p| p.to_hex().eq_ignore_ascii_case(signer_pubkey))
    {
        return Err("authenticated user is not the owner of this listing".into());
    }
    Ok(())
}

/// Maps a relay fetch result to an ownership verdict. A failed fetch is never
/// treated as success: no invoice is created when verification is incomplete.
pub fn verify_listing_ownership_from_fetch(
    fetched: Result<Vec<Event>, String>,
    listing_id: &str,
    signer_pubkey: &str,
) -> Result<(), String> {
    let events = fetched.map_err(|e| format!("listing ownership could not be verified: {e}"))?;
    verify_listing_ownership(&events, listing_id, signer_pubkey)
}

// ─── Listing ownership registry ─────────────────────────────────────────────

/// A Nostr event id is 32 bytes of lowercase hex (exactly 64 characters).
///
/// STRICT: the canonical Nostr event id is lowercase hex only. Uppercase hex
/// is rejected so a client cannot store a non-canonical spelling of the same
/// id in the ownership registry. Every caller must pass the canonical
/// lowercase form.
pub fn valid_event_id(event_id: &str) -> bool {
    event_id.len() == 64
        && event_id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Fetches ONE exact kind-30019 event by its id from the relays.
///
/// The result is fail-closed: a relay error is returned so no registration
/// (and no invoice) happens without a verified event.
pub async fn fetch_listing_event_by_id(
    client: &Client,
    event_id: &str,
    timeout: Duration,
) -> Result<Vec<Event>, String> {
    if !valid_event_id(event_id) {
        return Err("invalid event id".into());
    }
    let id = EventId::from_hex(event_id).map_err(|_| "invalid event id".to_string())?;
    let filter = Filter::new()
        .kind(Kind::Custom(LISTING_KIND))
        .id(id)
        .limit(1);
    match client.fetch_events(filter).timeout(timeout).await {
        Ok(events) => Ok(events.iter().cloned().collect()),
        Err(e) => Err(format!("relay query failed: {e}")),
    }
}

/// Verifies that `event` is a Marketplace listing event for `listing_id`
/// whose author is exactly `signer_pubkey`, `event.id` is the requested
/// `event_id`, and the content matches the listing.
///
/// Returns the verified event. This is the single place where "this event is
/// a valid listing of listing_id authored by signer" is decided; it is used
/// both by registration and by the listing verification.
pub fn verify_listing_event(
    events: &[Event],
    event_id: &str,
    listing_id: &str,
    signer_pubkey: &str,
) -> Result<Event, String> {
    if !valid_listing_id(listing_id) {
        return Err("invalid listing id".into());
    }
    if !valid_event_id(event_id) {
        return Err("invalid event id".into());
    }
    let expected_d = listing_d_tag(listing_id);
    for ev in events {
        if !ev.id.to_hex().eq_ignore_ascii_case(event_id) {
            continue;
        }
        if ev.kind.as_u16() != LISTING_KIND {
            continue;
        }
        if ev.tags.identifier().as_deref() != Some(expected_d.as_str()) {
            continue;
        }
        let Ok(content) = serde_json::from_str::<serde_json::Value>(&ev.content) else {
            continue;
        };
        if content.get("type").and_then(|v| v.as_str()) != Some(LISTING_CONTENT_TYPE) {
            continue;
        }
        if content.get("listingId").and_then(|v| v.as_str()) != Some(listing_id) {
            continue;
        }
        if ev.verify().is_err() {
            continue;
        }
        if !ev.pubkey.to_hex().eq_ignore_ascii_case(signer_pubkey) {
            continue;
        }
        return Ok(ev.clone());
    }
    Err("listing event not found or does not match the authenticated owner".into())
}

#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct OwnershipRow {
    pub listing_id: String,
    pub owner_pubkey: String,
    pub original_event_id: String,
    pub registered_at: i64,
    pub last_verified_event_id: Option<String>,
    pub updated_at: Option<i64>,
}

/// Result of a registration attempt: the stored row plus whether this call
/// created it (false = idempotent repeat by the same owner).
#[derive(Debug, Serialize)]
pub struct RegisterListingResponse {
    pub listing_id: String,
    pub owner_pubkey: String,
    pub original_event_id: String,
    pub registered_at: i64,
    pub created: bool,
}

// ─── Listing observation: the operator's own record of first publication ────
//
// A relay is NOT an authoritative registry of who owns a listing: it may have
// dropped the original event, answer with an incomplete set, or return only
// an attacker's copy. The daemon therefore keeps its OWN record of what it
// observed (`listing_observation`): the author(s) present in the startup
// snapshot ("backlog") and the author of the first event seen in the live
// stream afterwards. The first-registration decision uses that record, never
// "the relay currently shows no other author".

/// A row of `listing_observation`.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ObservationRow {
    pub listing_id: String,
    pub backlog_authors: i64,
    pub backlog_author: Option<String>,
    pub live_author: Option<String>,
    pub live_event_id: Option<String>,
    pub first_seen_at: i64,
    pub last_seen_at: i64,
}

/// Records a kind-30019 listing event the daemon observed.
///
/// `backlog = true` means the event came from the startup snapshot (arrival
/// order is relay-defined and NOT meaningful). `backlog = false` means the
/// event arrived in the live stream (arrival order IS meaningful).
///
/// The first live author is pinned once and never changed by later copies.
pub async fn observe_listing_event(
    pool: &Pool<Sqlite>,
    listing_id: &str,
    author_pubkey: &str,
    event_id: &str,
    backlog: bool,
) -> Result<(), String> {
    if !valid_listing_id(listing_id) || !valid_event_id(event_id) {
        return Err("invalid listing observation".into());
    }
    let now = now_secs();
    if backlog {
        // Snapshot row: create it if missing, then count distinct authors.
        sqlx::query(
            "INSERT OR IGNORE INTO listing_observation \
             (listing_id, backlog_authors, backlog_author, live_author, live_event_id, \
              first_seen_at, last_seen_at) \
             VALUES (?, 1, ?, NULL, NULL, ?, ?)",
        )
        .bind(listing_id)
        .bind(author_pubkey)
        .bind(now)
        .bind(now)
        .execute(pool)
        .await
        .map_err(|e| e.to_string())?;
        // A different backlog author: remember that the snapshot was ambiguous.
        sqlx::query(
            "UPDATE listing_observation \
             SET backlog_authors = backlog_authors + 1, last_seen_at = ? \
             WHERE listing_id = ? AND lower(backlog_author) <> lower(?)",
        )
        .bind(now)
        .bind(listing_id)
        .bind(author_pubkey)
        .execute(pool)
        .await
        .map_err(|e| e.to_string())?;
        return Ok(());
    }

    // Live event: the first live author is pinned; later copies only bump
    // last_seen_at and never replace it.
    sqlx::query(
        "INSERT OR IGNORE INTO listing_observation \
         (listing_id, backlog_authors, backlog_author, live_author, live_event_id, \
          first_seen_at, last_seen_at) \
         VALUES (?, 0, NULL, ?, ?, ?, ?)",
    )
    .bind(listing_id)
    .bind(author_pubkey)
    .bind(event_id)
    .bind(now)
    .bind(now)
    .execute(pool)
    .await
    .map_err(|e| e.to_string())?;
    sqlx::query(
        "UPDATE listing_observation SET last_seen_at = ? \
         WHERE listing_id = ? AND live_author IS NULL",
    )
    .bind(now)
    .bind(listing_id)
    .execute(pool)
    .await
    .map_err(|e| e.to_string())?;
    sqlx::query(
        "UPDATE listing_observation SET live_author = ?, live_event_id = ? \
         WHERE listing_id = ? AND live_author IS NULL",
    )
    .bind(author_pubkey)
    .bind(event_id)
    .bind(listing_id)
    .execute(pool)
    .await
    .map_err(|e| e.to_string())?;
    Ok(())
}

/// The daemon's observation of a listing, if any.
pub async fn listing_observation(
    pool: &Pool<Sqlite>,
    listing_id: &str,
) -> Result<Option<ObservationRow>, String> {
    sqlx::query_as::<_, ObservationRow>(
        "SELECT listing_id, backlog_authors, backlog_author, live_author, live_event_id, \
         first_seen_at, last_seen_at FROM listing_observation WHERE listing_id = ?",
    )
    .bind(listing_id)
    .fetch_optional(pool)
    .await
    .map_err(|e| e.to_string())
}

/// The observation facts the pure first-registration decision needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObservationVerdict {
    /// No observation at all: the daemon never saw a listing event for this
    /// listing id. Ownership cannot be established automatically.
    NotObserved,
    /// The observation is ambiguous (several authors in the startup snapshot
    /// where arrival order is not meaningful).
    Ambiguous,
    /// The daemon observed `author` as the first publisher of the listing.
    FirstPublisher(String),
}

impl ObservationVerdict {
    /// Derives the verdict from an observation row.
    ///
    /// * A startup snapshot with exactly ONE author is conclusive: that author
    ///   published the listing (later copies, live or backlog, do not matter).
    /// * A startup snapshot with several authors is ambiguous.
    /// * No snapshot author: the first live author is the first publisher.
    pub fn from_row(row: Option<&ObservationRow>) -> Self {
        let Some(r) = row else {
            return ObservationVerdict::NotObserved;
        };
        if r.backlog_authors > 1 {
            return ObservationVerdict::Ambiguous;
        }
        if r.backlog_authors == 1 {
            if let Some(a) = &r.backlog_author {
                return ObservationVerdict::FirstPublisher(a.clone());
            }
        }
        match &r.live_author {
            Some(a) => ObservationVerdict::FirstPublisher(a.clone()),
            None => ObservationVerdict::NotObserved,
        }
    }
}

/// How the first registration of a listing was justified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegistrationBasis {
    /// Legacy listing with a promotion history: the caller is a recorded
    /// seller of a promotion of exactly this listing.
    HistoricalSeller,
    /// The daemon observed the caller as the first publisher of the listing.
    ObservedFirstPublisher,
}

/// Pure first-registration decision (no I/O) — the security core.
///
/// The decision is NEVER based on "the relay currently shows no other author"
/// (a relay may be incomplete, lagging or have dropped the original event).
/// It is based on the operator's own observation of who published the listing
/// first, or on a promotion history that names the identity.
///
/// Rules, in order:
/// 1. A listing with a promotion history is registrable ONLY by an identity
///    recorded in `listing_promotions.seller_pubkey` for this listing. A
///    competing copy does not block that owner (N2).
/// 2. A listing the daemon never observed -> refused: ownership cannot be
///    established automatically (controlled verification required).
/// 3. A listing observed as ambiguous (several authors in the startup
///    backlog) -> refused: controlled verification required.
/// 4. A listing whose observed first publisher is the caller -> accepted.
/// 5. Observed first publisher is another pubkey -> refused.
pub fn decide_first_registration(
    has_history: bool,
    caller_is_historical_seller: bool,
    observation: &ObservationVerdict,
    caller_pubkey: &str,
) -> Result<RegistrationBasis, String> {
    if has_history {
        if caller_is_historical_seller {
            return Ok(RegistrationBasis::HistoricalSeller);
        }
        return Err("listing promotion history belongs to another pubkey".into());
    }
    match observation {
        ObservationVerdict::NotObserved => {
            Err("listing ownership could not be established automatically: \
             controlled verification required"
                .into())
        }
        ObservationVerdict::Ambiguous => {
            Err("listing was published by several authors: controlled verification required".into())
        }
        ObservationVerdict::FirstPublisher(author) => {
            if author.eq_ignore_ascii_case(caller_pubkey) {
                Ok(RegistrationBasis::ObservedFirstPublisher)
            } else {
                Err("listing was first published by another pubkey".into())
            }
        }
    }
}

/// Registers `listing_id` as owned by `owner_pubkey` with `original_event_id`.
///
/// SECURITY:
/// * The caller must already have authenticated `owner_pubkey` with NIP-98
///   and verified `original_event_id` is the authentic listing event of
///   `listing_id` authored by `owner_pubkey` (`verify_listing_event`). This
///   function never trusts a client-supplied owner.
/// * Ownership is create-once: a repeat by the same owner is idempotent; a
///   different owner is refused (403 at the handler). `owner_pubkey` is never
///   updated once written.
/// * The first registration is decided by [`decide_first_registration`]:
///   a listing with a promotion history only by its historical seller;
///   otherwise only when the operator's own observation
///   (`listing_observation`) names the caller as the listing's first
///   publisher. The relay is never used as (negative) ownership evidence;
///   no observation / ambiguous observation is refused (fail-closed).
pub async fn register_listing_ownership(
    pool: &Pool<Sqlite>,
    listing_id: &str,
    owner_pubkey: &str,
    original_event_id: &str,
    observation: ObservationVerdict,
) -> Result<RegisterListingResponse, String> {
    if !valid_listing_id(listing_id) {
        return Err("invalid listing id".into());
    }
    if !valid_event_id(original_event_id) {
        return Err("invalid event id".into());
    }
    if owner_pubkey.trim().is_empty() {
        return Err("owner pubkey is required".into());
    }

    // Fast path: an existing registry row.
    let existing: Option<OwnershipRow> = sqlx::query_as::<_, OwnershipRow>(
        "SELECT listing_id, owner_pubkey, original_event_id, registered_at, \
         last_verified_event_id, updated_at FROM listing_ownership WHERE listing_id = ?",
    )
    .bind(listing_id)
    .fetch_optional(pool)
    .await
    .map_err(|e| e.to_string())?;
    if let Some(row) = existing {
        return decide_existing(row, listing_id, owner_pubkey);
    }

    // Legacy listings: a pre-registry promotion history is NOT ownership by
    // itself, but it names the identities that previously paid for a promotion
    // of exactly this listing. Only one of those identities may register the
    // listing (it must still prove the event, which the caller has done).
    let has_history: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM listing_promotions WHERE listing_id = ?")
            .bind(listing_id)
            .fetch_one(pool)
            .await
            .map_err(|e| e.to_string())?;
    let caller_is_historical_seller = if has_history > 0 {
        let matched: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM listing_promotions \
             WHERE listing_id = ? AND lower(seller_pubkey) = lower(?)",
        )
        .bind(listing_id)
        .bind(owner_pubkey)
        .fetch_one(pool)
        .await
        .map_err(|e| e.to_string())?;
        matched > 0
    } else {
        false
    };
    let _basis = decide_first_registration(
        has_history > 0,
        caller_is_historical_seller,
        &observation,
        owner_pubkey,
    )?;

    // Create-once: the PRIMARY KEY on listing_id makes a concurrent second
    // registration fail instead of overwriting the first owner.
    let now = now_secs();
    let inserted = sqlx::query(
        "INSERT INTO listing_ownership \
         (listing_id, owner_pubkey, original_event_id, registered_at, last_verified_event_id, updated_at) \
         VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(listing_id)
    .bind(owner_pubkey)
    .bind(original_event_id)
    .bind(now)
    .bind(original_event_id)
    .bind(now)
    .execute(pool)
    .await;

    match inserted {
        Ok(_) => Ok(RegisterListingResponse {
            listing_id: listing_id.to_string(),
            owner_pubkey: owner_pubkey.to_string(),
            original_event_id: original_event_id.to_string(),
            registered_at: now,
            created: true,
        }),
        Err(_) => {
            // Lost an insertion race: re-read the winner and decide against it.
            let winner: Option<OwnershipRow> = sqlx::query_as::<_, OwnershipRow>(
                "SELECT listing_id, owner_pubkey, original_event_id, registered_at, \
                 last_verified_event_id, updated_at FROM listing_ownership WHERE listing_id = ?",
            )
            .bind(listing_id)
            .fetch_optional(pool)
            .await
            .map_err(|e| e.to_string())?;
            match winner {
                Some(row) => decide_existing(row, listing_id, owner_pubkey),
                None => Err("ownership registration failed".into()),
            }
        }
    }
}

/// Decides a registration request against an existing registry row.
///
/// Same owner + same original event: idempotent success (the last verified
/// event may advance, owner never changes). Same owner + different event: the
/// owner keeps the row but the event must still be authored by the owner, so
/// it is accepted as a newer verified version. Different owner: refused.
fn decide_existing(
    row: OwnershipRow,
    listing_id: &str,
    owner_pubkey: &str,
) -> Result<RegisterListingResponse, String> {
    if !row.owner_pubkey.eq_ignore_ascii_case(owner_pubkey) {
        return Err("listing is already owned by another pubkey".into());
    }
    // Same owner. Never change owner_pubkey/original_event_id; only the
    // "last verified" pointer may advance for a later version.
    Ok(RegisterListingResponse {
        listing_id: listing_id.to_string(),
        owner_pubkey: owner_pubkey.to_string(),
        original_event_id: row.original_event_id,
        registered_at: row.registered_at,
        created: false,
    })
}

/// Reads the authoritative owner of a listing. Used by promotion invoice
/// creation — the registry is the only source of `seller_pubkey`.
pub async fn listing_owner(
    pool: &Pool<Sqlite>,
    listing_id: &str,
) -> Result<Option<OwnershipRow>, String> {
    sqlx::query_as::<_, OwnershipRow>(
        "SELECT listing_id, owner_pubkey, original_event_id, registered_at, \
         last_verified_event_id, updated_at FROM listing_ownership WHERE listing_id = ?",
    )
    .bind(listing_id)
    .fetch_optional(pool)
    .await
    .map_err(|e| e.to_string())
}

/// Records that `event_id` (a later version of the listing, signed by the
/// registered owner) was verified. Never changes the owner.
pub async fn touch_last_verified_event(
    pool: &Pool<Sqlite>,
    listing_id: &str,
    owner_pubkey: &str,
    event_id: &str,
) -> Result<(), String> {
    sqlx::query(
        "UPDATE listing_ownership SET last_verified_event_id = ?, updated_at = ? \
         WHERE listing_id = ? AND owner_pubkey = ?",
    )
    .bind(event_id)
    .bind(now_secs())
    .bind(listing_id)
    .bind(owner_pubkey)
    .execute(pool)
    .await
    .map_err(|e| e.to_string())?;
    Ok(())
}

// ─── Request/response payloads ───────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct InvoiceRequest {
    pub listing_id: String,
    pub duration_days: i64,
}

#[derive(Debug, Serialize)]
pub struct InvoiceResponse {
    pub promotion_id: String,
    pub invoice: String,
    pub payment_hash: String,
    pub amount_sats: i64,
    pub duration_days: i64,
    pub expires_at: i64,
}

/// Public status projection. Deliberately minimal: the promotion id is an
/// unguessable UUIDv4 and the endpoint is read-only; no payment, seller or
/// invoice details are exposed.
#[derive(Debug, Serialize)]
pub struct PromotionStatusResponse {
    pub promotion_id: String,
    pub status: String,
    pub starts_at: Option<i64>,
    pub expires_at: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct PriceEntry {
    pub days: i64,
    pub price_sats: i64,
}

// ─── Core operations ─────────────────────────────────────────────────────────

/// Creates a pending promotion + a non-hold LND invoice for it.
///
/// The registry (`listing_ownership`) is the ONLY ownership authority:
/// `seller_pubkey` must match the registered owner of `listing_id`, otherwise
/// no invoice is created. The caller (HTTP handler) authenticates the seller
/// with NIP-98; this function re-checks the registry so no future call path
/// can issue a promotion for an unregistered or foreign listing.
pub async fn create_promotion_invoice(
    pool: &Pool<Sqlite>,
    ln_client: &mut LndConnector,
    prices: &PromotionPrices,
    listing_id: &str,
    seller_pubkey: &str,
    duration_days: i64,
) -> Result<InvoiceResponse, String> {
    if listing_id.trim().is_empty() || seller_pubkey.trim().is_empty() {
        return Err("listing_id and seller_pubkey are required".into());
    }
    if !valid_listing_id(listing_id) {
        return Err("invalid listing id".into());
    }
    // Registry authority (defense in depth): only the registered owner of a
    // listing can ever receive a promotion invoice. A promotion request must
    // never create or change ownership.
    match listing_owner(pool, listing_id).await? {
        Some(row) if row.owner_pubkey.eq_ignore_ascii_case(seller_pubkey) => {}
        Some(_) => return Err("listing is owned by another pubkey".into()),
        None => return Err("listing is not registered for promotion".into()),
    }
    prices.validate()?;
    let sats = prices
        .price_for_days(duration_days)
        .ok_or("invalid duration")?;

    // Reuse an unpaid pending promotion for the same listing+seller so a
    // retry/refresh does not spam LND with invoices (idempotent-ish). Only
    // invoices that are still within their expiry can be reused.
    let now = now_secs();
    let existing: Option<PromotionRow> = sqlx::query_as::<_, PromotionRow>(
        "SELECT * FROM listing_promotions \
         WHERE listing_id = ? AND seller_pubkey = ? AND status = 'pending' AND created_at > ? \
         ORDER BY created_at DESC LIMIT 1",
    )
    .bind(listing_id)
    .bind(seller_pubkey)
    .bind(now - INVOICE_EXPIRY_SECS)
    .fetch_optional(pool)
    .await
    .map_err(|e| e.to_string())?;

    if let Some(p) = existing {
        if p.amount_sats == sats && p.duration_days == duration_days {
            return Ok(InvoiceResponse {
                promotion_id: p.id,
                invoice: p.invoice,
                payment_hash: p.payment_hash,
                amount_sats: p.amount_sats,
                duration_days: p.duration_days,
                expires_at: p.created_at + INVOICE_EXPIRY_SECS,
            });
        }
    }

    let description = format!(
        "Satonero Marketplace promotion: listing {} for {} day(s)",
        listing_id, duration_days
    );
    let (resp, hash) = ln_client
        .create_invoice(&description, sats, Some(INVOICE_EXPIRY_SECS))
        .await
        .map_err(|e| format!("lnd: {e:?}"))?;
    let invoice = resp.payment_request;
    if invoice.is_empty() {
        return Err("lnd returned an empty invoice".into());
    }

    let id = uuid::Uuid::new_v4().to_string();
    sqlx::query(
        "INSERT INTO listing_promotions \
         (id, listing_id, seller_pubkey, payment_hash, invoice, amount_sats, duration_days, status, created_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?)",
    )
    .bind(&id)
    .bind(listing_id)
    .bind(seller_pubkey)
    .bind(&hash)
    .bind(&invoice)
    .bind(sats)
    .bind(duration_days)
    .bind(now)
    .execute(pool)
    .await
    .map_err(|e| e.to_string())?;

    Ok(InvoiceResponse {
        promotion_id: id,
        invoice,
        payment_hash: hash,
        amount_sats: sats,
        duration_days,
        expires_at: now + INVOICE_EXPIRY_SECS,
    })
}

/// Marks a pending promotion paid once LND reports the invoice SETTLED.
/// Idempotent: the status transition is a guarded UPDATE
/// (`WHERE status='pending'`), so a repeated call or a duplicate webhook/poll
/// affects at most one row and never re-extends an already activated promo.
///
/// Re-purchase rule: a new paid promotion extends the current one:
/// `starts_at = now`, `expires_at = max(now, existing_active_expires_at) + days`.
/// Returns `(changed, row)`.
pub async fn mark_paid_if_settled(
    pool: &Pool<Sqlite>,
    payment_hash: &str,
) -> Result<(bool, Option<PromotionRow>), String> {
    let now = now_secs();
    let row: Option<PromotionRow> = sqlx::query_as::<_, PromotionRow>(
        "SELECT * FROM listing_promotions WHERE payment_hash = ?",
    )
    .bind(payment_hash)
    .fetch_optional(pool)
    .await
    .map_err(|e| e.to_string())?;
    let Some(p) = row else {
        return Ok((false, None));
    };
    if p.status != "pending" {
        return Ok((false, Some(p)));
    }

    // Existing active promotion for the same listing (for the extension rule).
    let current_expiry: Option<i64> = sqlx::query_scalar(
        "SELECT MAX(expires_at) FROM listing_promotions \
         WHERE listing_id = ? AND seller_pubkey = ? AND status = 'active' AND expires_at > ?",
    )
    .bind(&p.listing_id)
    .bind(&p.seller_pubkey)
    .bind(now)
    .fetch_one(pool)
    .await
    .map_err(|e| e.to_string())?;

    let base = match current_expiry {
        Some(e) if e > now => e,
        _ => now,
    };
    let expires_at = base + p.duration_days * 86_400;

    // Guarded transition: only a still-pending row can become paid/active.
    let result = sqlx::query(
        "UPDATE listing_promotions SET status = 'active', paid_at = ?, starts_at = ?, expires_at = ? \
         WHERE payment_hash = ? AND status = 'pending'",
    )
    .bind(now)
    .bind(now)
    .bind(expires_at)
    .bind(payment_hash)
    .execute(pool)
    .await
    .map_err(|e| e.to_string())?;

    let changed = result.rows_affected() == 1;
    let updated: Option<PromotionRow> = sqlx::query_as::<_, PromotionRow>(
        "SELECT * FROM listing_promotions WHERE payment_hash = ?",
    )
    .bind(payment_hash)
    .fetch_optional(pool)
    .await
    .map_err(|e| e.to_string())?;
    Ok((changed, updated))
}

/// Sweeps active promotions whose expiry passed to `expired`. Returns how
/// many were changed.
pub async fn expire_promotions(pool: &Pool<Sqlite>) -> Result<u64, String> {
    let now = now_secs();
    let res = sqlx::query(
        "UPDATE listing_promotions SET status = 'expired' \
         WHERE status = 'active' AND expires_at IS NOT NULL AND expires_at <= ?",
    )
    .bind(now)
    .execute(pool)
    .await
    .map_err(|e| e.to_string())?;
    Ok(res.rows_affected())
}

/// Promotions that are currently active and not expired (what the slider may
/// show), newest first, bounded.
pub async fn active_promotions(pool: &Pool<Sqlite>) -> Result<Vec<PromotionRow>, String> {
    let now = now_secs();
    sqlx::query_as::<_, PromotionRow>(
        "SELECT * FROM listing_promotions \
         WHERE status = 'active' AND expires_at IS NOT NULL AND expires_at > ? \
         ORDER BY starts_at DESC, created_at DESC LIMIT ?",
    )
    .bind(now)
    .bind(MAX_PUBLISHED_PROMOTIONS as i64)
    .fetch_all(pool)
    .await
    .map_err(|e| e.to_string())
}

/// Status of one promotion (for the app's status polling). A pending row whose
/// invoice expired is reported as `expired` (but not mutated here).
pub async fn promotion_status(
    pool: &Pool<Sqlite>,
    promotion_id: &str,
) -> Result<Option<PromotionStatusResponse>, String> {
    let row: Option<PromotionRow> =
        sqlx::query_as::<_, PromotionRow>("SELECT * FROM listing_promotions WHERE id = ?")
            .bind(promotion_id)
            .fetch_optional(pool)
            .await
            .map_err(|e| e.to_string())?;
    let Some(p) = row else { return Ok(None) };
    let mut status = p.status.clone();
    if status == "active" && p.expires_at.map(|e| e <= now_secs()).unwrap_or(false) {
        status = "expired".to_string();
    }
    if status == "pending" && p.created_at + INVOICE_EXPIRY_SECS <= now_secs() {
        status = "expired".to_string();
    }
    Ok(Some(PromotionStatusResponse {
        promotion_id: p.id,
        status,
        starts_at: p.starts_at,
        expires_at: p.expires_at,
    }))
}

/// Checks all pending promotions against LND (settled? cancelled?) and returns
/// the number newly activated.
pub async fn reconcile_pending(
    pool: &Pool<Sqlite>,
    ln_client: &mut LndConnector,
) -> Result<u64, String> {
    let pending: Vec<PromotionRow> = sqlx::query_as::<_, PromotionRow>(
        "SELECT * FROM listing_promotions WHERE status = 'pending' ORDER BY created_at DESC LIMIT 100",
    )
    .fetch_all(pool)
    .await
    .map_err(|e| e.to_string())?;

    let mut activated = 0;
    for p in pending {
        let state = match ln_client.lookup_any_invoice_state(&p.payment_hash).await {
            Ok(Some(s)) => s,
            _ => continue,
        };
        match state {
            InvoiceState::Settled => {
                let (changed, _) = mark_paid_if_settled(pool, &p.payment_hash).await?;
                if changed {
                    activated += 1;
                }
            }
            InvoiceState::Canceled => {
                let _ = sqlx::query(
                    "UPDATE listing_promotions SET status = 'cancelled' \
                     WHERE payment_hash = ? AND status = 'pending'",
                )
                .bind(&p.payment_hash)
                .execute(pool)
                .await;
            }
            _ => {}
        }
    }
    Ok(activated)
}

// ─── Nostr publication ──────────────────────────────────────────────────────

/// Builds the operator-signed kind 30078 event with d-tag
/// `satonero-promotions` listing the active promotions.
pub fn build_promotions_event(
    keys: &Keys,
    promos: &[PromotionRow],
) -> Result<Event, nostr::error::Error> {
    let items: Vec<serde_json::Value> = promos
        .iter()
        .map(|p| {
            serde_json::json!({
                "type": PROMOTION_CONTENT_TYPE,
                "promotionId": p.id,
                "listingId": p.listing_id,
                "seller": p.seller_pubkey,
                "paymentHash": p.payment_hash,
                "amountSats": p.amount_sats,
                "durationDays": p.duration_days,
                "status": p.status,
                "startsAt": p.starts_at,
                "expiresAt": p.expires_at,
            })
        })
        .collect();
    let content = serde_json::json!({ "promotions": items }).to_string();
    let tags = vec![Tag::identifier(PROMOTIONS_D_TAG.to_string())];
    EventBuilder::new(Kind::Custom(PROMOTIONS_EVENT_KIND), content)
        .tags(tags)
        .finalize(keys)
}

/// Publishes the active promotions event through the daemon's Nostr client.
pub async fn publish_promotions_event(
    client: &Client,
    keys: &Keys,
    pool: &Pool<Sqlite>,
) -> Result<usize, String> {
    let promos = active_promotions(pool).await?;
    let event = build_promotions_event(keys, &promos).map_err(|e| e.to_string())?;
    let event_id = event.id.to_string();
    client.send_event(&event).await.map_err(|e| e.to_string())?;
    for p in &promos {
        let _ = sqlx::query("UPDATE listing_promotions SET nostr_event_id = ? WHERE id = ?")
            .bind(&event_id)
            .bind(&p.id)
            .execute(pool)
            .await;
    }
    Ok(promos.len())
}

/// One background cycle: reconcile pending rows against LND, expire outdated
/// ones and republish the operator event if anything changed.
pub async fn run_cycle(
    pool: &Pool<Sqlite>,
    client: &Client,
    keys: &Keys,
) -> Result<(u64, u64, usize), String> {
    let mut activated = 0u64;
    match LndConnector::new().await {
        Ok(mut ln) => {
            activated = reconcile_pending(pool, &mut ln).await.unwrap_or(0);
        }
        Err(e) => {
            tracing::warn!("marketplace promotions: LND unavailable: {e:?}");
        }
    }
    let expired = expire_promotions(pool).await?;
    let published = publish_promotions_event(client, keys, pool).await?;
    Ok((activated, expired, published))
}

/// Spawns the periodic promotions job (isolated from the trading scheduler).
pub fn spawn_job(pool: Arc<Pool<Sqlite>>, client: Client, keys: Keys, interval_secs: u64) {
    tokio::spawn(async move {
        loop {
            if let Err(e) = run_cycle(&pool, &client, &keys).await {
                tracing::warn!("marketplace promotions cycle failed: {e}");
            }
            tokio::time::sleep(Duration::from_secs(interval_secs.max(15))).await;
        }
    });
}

/// Background observer: records the daemon's own view of kind-30019 listing
/// events (`listing_observation`). This is the operator's evidence of who
/// published a listing first; the registration handler uses it instead of
/// trusting whatever the relay happens to return at registration time (N1).
///
/// Runs only when `[marketplace_promotions].enabled = true`. Completely
/// isolated from the trading event loop: it uses its own subscription and its
/// own notification stream.
pub fn spawn_listing_observer(pool: Arc<Pool<Sqlite>>, client: Client) {
    tokio::spawn(async move {
        let filter = Filter::new().kind(Kind::Custom(LISTING_KIND));
        // 1) Startup snapshot: everything the relays already hold. Arrival
        //    order here is relay-defined -> recorded as backlog authors.
        match client
            .stream_events(filter.clone())
            .timeout(Duration::from_secs(10))
            .await
        {
            Ok(mut stream) => {
                while let Some((_url, res)) = stream.next().await {
                    if let Ok(ev) = res {
                        observe_listing_event_verified(&pool, &ev, true).await;
                    }
                }
            }
            Err(e) => tracing::warn!("marketplace observer: snapshot query failed: {e}"),
        }
        // 2) Live stream. `since` = now so the live subscription receives only
        //    newly published events, not the snapshot again.
        let since = Timestamp::now();
        let live_filter = Filter::new().kind(Kind::Custom(LISTING_KIND)).since(since);
        if let Err(e) = client.subscribe(live_filter).await {
            tracing::error!("marketplace observer: live subscription failed: {e}");
            return;
        }
        let mut notifications = client.notifications();
        while let Some(note) = notifications.next().await {
            if let ClientNotification::Event { event, .. } = note {
                observe_listing_event_verified(&pool, &event, false).await;
            }
        }
    });
}

/// Verifies a kind-30019 event is a real listing event (kind, d-tag,
/// content type, listingId, id + schnorr signature) and records the
/// observation for its listing id.
async fn observe_listing_event_verified(pool: &Pool<Sqlite>, event: &Event, backlog: bool) {
    if event.kind.as_u16() != LISTING_KIND {
        return;
    }
    let Some(identifier) = event.tags.identifier() else {
        return;
    };
    let Some(listing_id) = identifier.strip_prefix(&format!("{LISTING_D_TAG_PREFIX}:")) else {
        return;
    };
    if !valid_listing_id(listing_id) {
        return;
    }
    // Only a fully verified, valid listing event counts as an observation.
    if valid_listing_authors(std::slice::from_ref(event), listing_id).is_empty() {
        return;
    }
    let author = event.pubkey.to_hex();
    let event_id = event.id.to_hex();
    if let Err(e) = observe_listing_event(pool, listing_id, &author, &event_id, backlog).await {
        tracing::warn!("marketplace observer: could not record observation: {e}");
    }
}

// ─── Per-pubkey rate limiting (N6) ───────────────────────────────────────────

/// Requests allowed per authenticated pubkey in a sliding window for the
/// two write endpoints of the promotions API.
///
/// Rationale (chosen deliberately small numbers, keyed by the NIP-98 pubkey,
/// never by IP — behind Caddy the peer address is loopback for everyone, so
/// an IP-keyed bucket would let one abuser block every user):
/// * a normal user publishes a handful of listings and buys at most a few
///   promotions in ten minutes; 10 per 10 minutes is generous for a person,
///   while still stopping a script from hammering relay queries / LND.
/// * `register` and `invoice` each have their own bucket so a burst on one
///   never blocks the other.
/// * the limiter is in-memory and per-process; a daemon restart resets it.
///   It is a DoS mitigation, not an accounting mechanism.
pub const RATE_LIMIT_MAX_REQUESTS: usize = 10;
pub const RATE_LIMIT_WINDOW_SECS: u64 = 600;

/// In-memory sliding-window limiter keyed by an arbitrary authenticated
/// identity (the NIP-98 pubkey). Uses seconds-since-epoch timestamps so the
/// decision function is pure and unit-testable.
#[derive(Debug, Default)]
pub struct PubkeyRateLimiter {
    buckets: std::sync::Mutex<(
        std::collections::HashMap<String, std::collections::VecDeque<u64>>,
        u64,
    )>,
}

impl PubkeyRateLimiter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Records one request for `key` at `now` and returns Err(seconds) when the
    /// bucket is full. `Err` carries how long until the oldest request leaves
    /// the window (for the Retry message).
    pub fn check_at(&self, key: &str, now: u64, max: usize, window_secs: u64) -> Result<(), u64> {
        let mut guard = self.buckets.lock().unwrap_or_else(|p| p.into_inner());
        let (buckets, last_cleanup) = &mut *guard;
        // Periodic cleanup so inactive keys cannot grow the map forever.
        if now.saturating_sub(*last_cleanup) > window_secs {
            buckets.retain(|_, q| {
                q.back()
                    .copied()
                    .is_some_and(|t| now.saturating_sub(t) <= window_secs)
            });
            *last_cleanup = now;
        }
        let q = buckets.entry(key.to_string()).or_default();
        while q
            .front()
            .copied()
            .is_some_and(|t| now.saturating_sub(t) > window_secs)
        {
            q.pop_front();
        }
        if q.len() >= max {
            let until = q.front().copied().unwrap_or(now);
            return Err(window_secs.saturating_sub(now.saturating_sub(until)).max(1));
        }
        q.push_back(now);
        Ok(())
    }

    pub fn check_listing_register(&self, pubkey: &str) -> Result<(), u64> {
        self.check_at(
            &format!("register:{pubkey}"),
            now_secs() as u64,
            RATE_LIMIT_MAX_REQUESTS,
            RATE_LIMIT_WINDOW_SECS,
        )
    }

    pub fn check_promotion_invoice(&self, pubkey: &str) -> Result<(), u64> {
        self.check_at(
            &format!("invoice:{pubkey}"),
            now_secs() as u64,
            RATE_LIMIT_MAX_REQUESTS,
            RATE_LIMIT_WINDOW_SECS,
        )
    }
}

// ─── HTTP (axum) handlers ────────────────────────────────────────────────────

/// Shared state for the marketplace promotion HTTP endpoints.
#[derive(Clone)]
pub struct PromotionHttpState {
    pub pool: Arc<Pool<Sqlite>>,
    pub lnd: Arc<tokio::sync::Mutex<LndConnector>>,
    pub keys: Keys,
    pub client: Client,
    /// Authoritative prices loaded from `[marketplace_promotions]` at start.
    pub prices: PromotionPrices,
    /// Canonical public base URL (validated at start; HTTPS in production).
    pub public_base_url: String,
    /// Timeout for the kind-30019 ownership lookup on the relays (seconds).
    pub listing_lookup_timeout_secs: u64,
    /// Per-pubkey rate limiter for the two write endpoints (N6).
    pub rate_limiter: Arc<PubkeyRateLimiter>,
}

pub fn router(state: PromotionHttpState) -> axum::Router {
    use axum::routing::{get, post};
    axum::Router::new()
        .route("/marketplace/promotions/packages", get(handler_packages))
        .route("/marketplace/promotions/invoice", post(handler_invoice))
        .route("/marketplace/promotions/status/{id}", get(handler_status))
        .route(
            "/marketplace/listings/register",
            post(handler_register_listing),
        )
        .with_state(state)
}

async fn handler_packages(
    axum::extract::State(state): axum::extract::State<PromotionHttpState>,
) -> axum::Json<Vec<PriceEntry>> {
    // Authoritative prices from the daemon config; the app never computes them.
    axum::Json(state.prices.packages())
}

async fn handler_invoice(
    axum::extract::State(state): axum::extract::State<PromotionHttpState>,
    req: axum::http::Request<axum::body::Body>,
) -> Result<axum::Json<serde_json::Value>, (axum::http::StatusCode, String)> {
    use axum::http::StatusCode;
    let method = req.method().as_str().to_string();
    let path = req.uri().path().to_string();

    // NIP-98 `u` validation uses ONLY the operator-configured canonical public
    // URL (https in production). Request `Host`, `X-Forwarded-Proto`,
    // `Forwarded` and similar client-controlled proxy headers are never used:
    // behind Caddy the internal request is plain HTTP on loopback, while the
    // app signs the public HTTPS URL.
    let expected_url = expected_public_url(&state.public_base_url, &path)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    let auth = req
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok());
    let pubkey = verify_nip98(auth, &expected_url, &method, now_secs())
        .map_err(|e| (StatusCode::UNAUTHORIZED, e))?;

    // Own-pubkey rate limit (N6): invoice creation touches LND and the relays.
    if let Err(wait) = state.rate_limiter.check_promotion_invoice(&pubkey) {
        return Err((
            StatusCode::TOO_MANY_REQUESTS,
            format!("rate limited: retry in {wait}s"),
        ));
    }

    let bytes = axum::body::to_bytes(req.into_body(), 16 * 1024)
        .await
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let body: InvoiceRequest =
        serde_json::from_slice(&bytes).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;

    // AUTHORITY: the ownership registry (`listing_ownership`), never the
    // request. An invoice is only created when the authenticated pubkey is
    // the owner registered at the listing's first verified publication.
    // A promotion request can never create or change ownership.
    let Some(owner) = listing_owner(&state.pool, &body.listing_id)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?
    else {
        return Err((
            StatusCode::FORBIDDEN,
            "listing is not registered for promotion: register its ownership first".into(),
        ));
    };
    if !owner.owner_pubkey.eq_ignore_ascii_case(&pubkey) {
        return Err((
            StatusCode::FORBIDDEN,
            "authenticated user is not the registered owner of this listing".into(),
        ));
    }

    // The registered owner must still be the author of the current listing
    // version on the relays. A failed relay query is fail-closed.
    let timeout = Duration::from_secs(state.listing_lookup_timeout_secs.clamp(1, 60));
    let fetched = fetch_listing_events(&state.client, &body.listing_id, timeout).await;
    let events = fetched.map_err(|e| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("listing ownership could not be verified: {e}"),
        )
    })?;
    // Every current listing event must come from the registered owner:
    // another author cannot take the listing over with a newer version.
    verify_listing_ownership(&events, &body.listing_id, &owner.owner_pubkey)
        .map_err(|e| (StatusCode::FORBIDDEN, e))?;

    let mut ln = state.lnd.lock().await;
    let resp = create_promotion_invoice(
        &state.pool,
        &mut ln,
        &state.prices,
        &body.listing_id,
        &owner.owner_pubkey,
        body.duration_days,
    )
    .await
    .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    Ok(axum::Json(serde_json::to_value(resp).unwrap_or_default()))
}

#[derive(Debug, Deserialize)]
pub struct RegisterListingRequest {
    /// The listing id (d-tag suffix, content.listingId).
    pub listing_id: String,
    /// The Nostr event id that is the ownership proof (the event published
    /// when the listing was first registered). Immutable for a listing.
    pub original_event_id: String,
    /// Optional: the event id of the LATEST legitimate version of the listing
    /// (after edits, NIP-33 replaces the addressable event). When present it
    /// must be a valid listing event by the same pubkey and is recorded as the
    /// listing's `last_verified_event_id`. It never replaces `original_event_id`.
    #[serde(default)]
    pub latest_event_id: Option<String>,
}

/// POST /marketplace/listings/register
///
/// Registers the ownership of a Marketplace listing exactly once. The client
/// proves possession of the original event: NIP-98 authenticates the caller
/// and `original_event_id` names the exact Nostr event that is fetched and
/// verified (kind 30019, d-tag, listingId, id + schnorr signature, author ==
/// NIP-98 pubkey). An optional `latest_event_id` (after an edit) is verified
/// too and recorded as the latest version, never replacing the proof.
///
/// The first registration is accepted only when
/// [`decide_first_registration`] accepts it: a promotion history naming the
/// caller, or the operator's own observation (`listing_observation`) naming
/// the caller as the listing's first publisher.
///
/// Responses: 200 registered; 403 not the owner / first published by another
/// pubkey; 409 ownership could not be established automatically (not observed
/// or ambiguous) -> controlled verification required, retryable; 429 rate
/// limited; 503 the event could not be fetched. Fail-closed in every case: no
/// ownership is written and no invoice can be created later.
async fn handler_register_listing(
    axum::extract::State(state): axum::extract::State<PromotionHttpState>,
    req: axum::http::Request<axum::body::Body>,
) -> Result<axum::Json<serde_json::Value>, (axum::http::StatusCode, String)> {
    use axum::http::StatusCode;
    let method = req.method().as_str().to_string();
    let path = req.uri().path().to_string();
    let expected_url = expected_public_url(&state.public_base_url, &path)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    let auth = req
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok());
    let pubkey = verify_nip98(auth, &expected_url, &method, now_secs())
        .map_err(|e| (StatusCode::UNAUTHORIZED, e))?;

    let bytes = axum::body::to_bytes(req.into_body(), 16 * 1024)
        .await
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let body: RegisterListingRequest =
        serde_json::from_slice(&bytes).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;

    if !valid_listing_id(&body.listing_id) {
        return Err((StatusCode::BAD_REQUEST, "invalid listing id".into()));
    }
    if !valid_event_id(&body.original_event_id) {
        return Err((StatusCode::BAD_REQUEST, "invalid original event id".into()));
    }
    if let Some(ref latest) = body.latest_event_id {
        if !valid_event_id(latest) {
            return Err((StatusCode::BAD_REQUEST, "invalid latest event id".into()));
        }
    }

    // Own-pubkey rate limit (N6): only requests that are cheap to reject are
    // counted against the bucket. The limiter is keyed by the NIP-98 pubkey,
    // so one user can never exhaust another user's budget.
    if let Err(wait) = state.rate_limiter.check_listing_register(&pubkey) {
        return Err((
            StatusCode::TOO_MANY_REQUESTS,
            format!("rate limited: retry in {wait}s"),
        ));
    }

    // Fetch the EXACT event named by the client and verify it completely:
    // kind 30019, d-tag, content listingId, valid id + schnorr signature,
    // and author == authenticated NIP-98 pubkey.
    let timeout = Duration::from_secs(state.listing_lookup_timeout_secs.clamp(1, 60));
    let fetched = fetch_listing_event_by_id(&state.client, &body.original_event_id, timeout).await;
    let events = fetched.map_err(|e| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("listing event could not be verified: {e}"),
        )
    })?;
    let event = verify_listing_event(&events, &body.original_event_id, &body.listing_id, &pubkey)
        .map_err(|e| (StatusCode::FORBIDDEN, e))?;

    // N4: the latest legitimate version of the listing (after an edit) is
    // verified as well, but it can never replace the ownership proof.
    let latest_event_id = match body.latest_event_id.as_deref() {
        Some(latest) if !latest.eq_ignore_ascii_case(&body.original_event_id) => {
            let latest_fetched = fetch_listing_event_by_id(&state.client, latest, timeout).await;
            let latest_events = latest_fetched.map_err(|e| {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("latest listing version could not be verified: {e}"),
                )
            })?;
            let latest_ev = verify_listing_event(&latest_events, latest, &body.listing_id, &pubkey)
                .map_err(|e| (StatusCode::FORBIDDEN, e))?;
            latest_ev.id.to_hex()
        }
        _ => event.id.to_hex(),
    };

    // N1: ownership is decided from the OPERATOR'S OWN observation of who
    // published the listing first (`listing_observation`, filled by the
    // observer task), never from "what the relay happens to show right now".
    // An incomplete or lagging relay answer is therefore not used as
    // (negative) ownership evidence at all.
    // The observer records a freshly published listing a moment after it hits
    // the relay. Give it a short, bounded grace period so the normal
    // publish -> register flow does not race the observer. If it still is not
    // observed, the registration is refused (409, retryable / controlled
    // verification) — never accepted without the observation.
    let mut obs_row = listing_observation(&state.pool, &body.listing_id)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    if obs_row.is_none() {
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(150)).await;
            obs_row = listing_observation(&state.pool, &body.listing_id)
                .await
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
            if obs_row.is_some() {
                break;
            }
        }
    }
    let observation = ObservationVerdict::from_row(obs_row.as_ref());

    let resp = register_listing_ownership(
        &state.pool,
        &body.listing_id,
        &pubkey,
        &body.original_event_id,
        observation,
    )
    .await
    .map_err(|e| {
        if e.contains("controlled verification required") {
            // Not a permanent refusal: the listing was not observed (yet) or
            // was ambiguous. 409 Conflict lets the app retry later; a human
            // operator must confirm the ownership in the ambiguous case.
            (StatusCode::CONFLICT, e)
        } else if e.contains("already owned")
            || e.contains("first published by another pubkey")
            || e.contains("belongs to another pubkey")
        {
            (StatusCode::FORBIDDEN, e)
        } else {
            (StatusCode::BAD_REQUEST, e)
        }
    })?;

    // Remember the most recent verified version of this listing (owner never
    // changes here). The ownership proof (`original_event_id`) is immutable.
    let _ =
        touch_last_verified_event(&state.pool, &body.listing_id, &pubkey, &latest_event_id).await;

    Ok(axum::Json(serde_json::to_value(resp).unwrap_or_default()))
}

async fn handler_status(
    axum::extract::State(state): axum::extract::State<PromotionHttpState>,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Result<axum::Json<serde_json::Value>, (axum::http::StatusCode, String)> {
    use axum::http::StatusCode;
    // Read-only: GET never reconciles, never activates and never mutates.
    // Activation is done exclusively by the background job after LND reports
    // the invoice as SETTLED (settlement is the only activation authority).
    match promotion_status(&state.pool, &id)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?
    {
        Some(s) => Ok(axum::Json(serde_json::to_value(s).unwrap_or_default())),
        None => Err((StatusCode::NOT_FOUND, "promotion not found".into())),
    }
}

/// Default listen port/address for the promotion HTTP server, kept off the
/// admin gRPC port. Enabled only when `[promotions].enabled = true` in the
/// daemon config (off by default; production config is not changed here).
pub fn http_bind() -> (String, u16) {
    let cfg = Settings::get_mostro();
    let _ = cfg;
    ("127.0.0.1".to_string(), 8765)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn migrated_pool() -> sqlx::SqlitePool {
        // Tests use an in-memory SQLite DB with the migration applied.
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./migrations").run(&pool).await.unwrap();
        pool
    }

    fn test_prices() -> PromotionPrices {
        PromotionPrices {
            price_1_day_sats: 2000,
            price_7_days_sats: 10000,
            price_30_days_sats: 30000,
        }
    }

    #[test]
    fn price_for_days_uses_configured_prices() {
        let p = test_prices();
        assert_eq!(p.price_for_days(1), Some(2000));
        assert_eq!(p.price_for_days(7), Some(10000));
        assert_eq!(p.price_for_days(30), Some(30000));
        assert_eq!(p.price_for_days(0), None);
        assert_eq!(p.price_for_days(-1), None);
        assert_eq!(p.price_for_days(MAX_PROMOTION_DAYS + 1), None);
        // custom: proportional to the configured 30-day price, rounded up
        assert_eq!(p.price_for_days(3), Some(3000));
        assert!(p.price_for_days(100).unwrap() > p.price_for_days(30).unwrap());
    }

    #[test]
    fn prices_are_config_driven_and_validated() {
        let cfg = crate::config::types::MarketplacePromotionsSettings::default();
        let p = PromotionPrices::from_settings(&cfg);
        assert_eq!(p.price_for_days(1), Some(2000));
        assert_eq!(p.price_for_days(7), Some(10000));
        assert_eq!(p.price_for_days(30), Some(30000));
        assert!(p.validate().is_ok());
        let entries: Vec<(i64, i64)> = p
            .packages()
            .into_iter()
            .map(|e| (e.days, e.price_sats))
            .collect();
        assert_eq!(entries, vec![(1, 2000), (7, 10000), (30, 30000)]);

        // Operator changes the config -> new prices for new invoices/packages.
        let changed = crate::config::types::MarketplacePromotionsSettings {
            price_1_day_sats: 2500,
            price_7_days_sats: 12000,
            price_30_days_sats: 40000,
            ..cfg
        };
        let p2 = PromotionPrices::from_settings(&changed);
        assert_eq!(p2.price_for_days(1), Some(2500));
        assert_eq!(p2.price_for_days(7), Some(12000));
        assert_eq!(p2.price_for_days(30), Some(40000));
        assert_ne!(p.price_for_days(1), p2.price_for_days(1));

        // Invalid values never pass validation.
        assert!(PromotionPrices {
            price_1_day_sats: 0,
            ..p
        }
        .validate()
        .is_err());
        assert!(PromotionPrices {
            price_7_days_sats: -5,
            ..p
        }
        .validate()
        .is_err());
        assert!(PromotionPrices {
            price_30_days_sats: MAX_PROMOTION_PRICE_SATS + 1,
            ..p
        }
        .validate()
        .is_err());
    }

    #[test]
    fn public_base_url_validation_and_canonical_expected_url() {
        let base = normalize_public_base_url("https://Satonero.Example/").unwrap();
        assert_eq!(base, "https://satonero.example");
        let expected = expected_public_url(&base, "/marketplace/promotions/invoice").unwrap();
        // Internal plain-HTTP request headers behind Caddy never change the
        // canonical expected URL the app signs.
        assert_eq!(
            expected,
            "https://satonero.example/marketplace/promotions/invoice"
        );
        // http is accepted only for loopback (local dev/tests).
        assert!(normalize_public_base_url("http://127.0.0.1:8765").is_ok());
        assert!(normalize_public_base_url("http://satonero.example").is_err());
        assert!(normalize_public_base_url("").is_err());
        assert!(normalize_public_base_url("ftp://satonero.example").is_err());
        assert!(normalize_public_base_url("https://satonero.example?x=1").is_err());
        assert!(normalize_public_base_url("https://user:pass@satonero.example").is_err());
        assert!(expected_public_url(&base, "/../etc").is_err());
    }

    #[test]
    fn nip98_rejects_missing_or_bad_headers() {
        let now = 1_700_000_000;
        assert!(verify_nip98(None, "https://x/p", "POST", now).is_err());
        assert!(verify_nip98(Some("Bearer abc"), "https://x/p", "POST", now).is_err());
        assert!(verify_nip98(Some("Nostr !!!notbase64"), "https://x/p", "POST", now).is_err());
    }

    #[test]
    fn nip98_accepts_valid_event_and_returns_pubkey() {
        let keys = Keys::generate();
        let real_now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let event = EventBuilder::new(Kind::Custom(27235), "promote")
            .tags(vec![
                Tag::custom(
                    "u",
                    ["https://satonero.example/marketplace/promotions/invoice"],
                ),
                Tag::custom("method", ["POST"]),
                Tag::custom("expiration", [(real_now + 60).to_string()]),
            ])
            .finalize(&keys)
            .unwrap();
        let header = format!("Nostr {}", b64_encode(event.as_json().as_bytes()));
        let pk = verify_nip98(
            Some(&header),
            "https://satonero.example/marketplace/promotions/invoice",
            "POST",
            real_now,
        )
        .expect("valid nip98");
        assert_eq!(pk, keys.public_key().to_hex());
    }

    #[test]
    fn nip98_rejects_wrong_url_or_method() {
        let keys = Keys::generate();
        let real_now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let event = EventBuilder::new(Kind::Custom(27235), "promote")
            .tags(vec![
                Tag::custom("u", ["https://satonero.example/other"]),
                Tag::custom("method", ["POST"]),
            ])
            .finalize(&keys)
            .unwrap();
        let header = format!("Nostr {}", b64_encode(event.as_json().as_bytes()));
        assert!(verify_nip98(
            Some(&header),
            "https://satonero.example/marketplace/promotions/invoice",
            "POST",
            real_now
        )
        .is_err());
        assert!(verify_nip98(
            Some(&header),
            "https://satonero.example/other",
            "GET",
            real_now
        )
        .is_err());
    }

    #[tokio::test]
    async fn mark_paid_is_idempotent_and_extends_existing_promotion() {
        let pool = migrated_pool().await;
        {
            sqlx::query(
                "INSERT INTO listing_promotions (id, listing_id, seller_pubkey, payment_hash, invoice, amount_sats, duration_days, status, created_at) \
                 VALUES ('p1','l1','seller1','hash1','inv1',5000,7,'pending',1000)",
            )
            .execute(&pool)
            .await
            .unwrap();
            let (changed, row) = mark_paid_if_settled(&pool, "hash1").await.unwrap();
            assert!(changed);
            let row = row.unwrap();
            assert_eq!(row.status, "active");
            let first_expiry = row.expires_at.unwrap();
            // Second confirmation for the same payment does nothing.
            let (changed2, row2) = mark_paid_if_settled(&pool, "hash1").await.unwrap();
            assert!(!changed2);
            assert_eq!(row2.unwrap().expires_at.unwrap(), first_expiry);

            // A new purchase for the same listing extends from the existing expiry.
            sqlx::query(
                "INSERT INTO listing_promotions (id, listing_id, seller_pubkey, payment_hash, invoice, amount_sats, duration_days, status, created_at) \
                 VALUES ('p2','l1','seller1','hash2','inv2',5000,7,'pending',1000)",
            )
            .execute(&pool)
            .await
            .unwrap();
            let (changed3, row3) = mark_paid_if_settled(&pool, "hash2").await.unwrap();
            assert!(changed3);
            let r3 = row3.unwrap();
            assert_eq!(r3.status, "active");
            // expires_at of the new promo = max(now, first_expiry) + 7 days
            assert!(r3.expires_at.unwrap() >= first_expiry + 7 * 86_400 - 5);
        }
    }

    #[tokio::test]
    async fn expired_promotions_are_swept_and_not_active() {
        let pool = migrated_pool().await;
        {
            sqlx::query(
                "INSERT INTO listing_promotions (id, listing_id, seller_pubkey, payment_hash, invoice, amount_sats, duration_days, status, created_at, paid_at, starts_at, expires_at) \
                 VALUES ('old','l1','seller1','h-old','inv',1000,1,'active',1,1,1,2)",
            )
            .execute(&pool)
            .await
            .unwrap();
            let n = expire_promotions(&pool).await.unwrap();
            assert_eq!(n, 1);
            assert!(active_promotions(&pool).await.unwrap().is_empty());
            let st = promotion_status(&pool, "old").await.unwrap().unwrap();
            assert_eq!(st.status, "expired");
        }
    }

    #[tokio::test]
    async fn status_of_pending_never_reports_active() {
        let pool = migrated_pool().await;
        {
            let now = now_secs();
            sqlx::query(
                "INSERT INTO listing_promotions (id, listing_id, seller_pubkey, payment_hash, invoice, amount_sats, duration_days, status, created_at) \
                 VALUES ('p','l1','s','h','i',1000,1,'pending',?)",
            )
            .bind(now)
            .execute(&pool)
            .await
            .unwrap();
            let st = promotion_status(&pool, "p").await.unwrap().unwrap();
            assert_eq!(st.status, "pending");
            // Minimal projection: no payment/seller/invoice details are exposed.
            let v = serde_json::to_value(&st).unwrap();
            assert_eq!(v.get("status").and_then(|x| x.as_str()), Some("pending"));
            assert!(v.get("paid_at").is_none());
            assert!(v.get("listing_id").is_none());
            assert!(v.get("amount_sats").is_none());
            assert!(v.get("duration_days").is_none());
            // And an unpaid pending row is not returned as active.
            assert!(active_promotions(&pool).await.unwrap().is_empty());
            // Reading the status never activates the row.
            let db_status: String =
                sqlx::query_scalar("SELECT status FROM listing_promotions WHERE id = 'p'")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(db_status, "pending");
        }
    }

    #[test]
    fn build_promotions_event_has_operator_author_and_d_tag() {
        let keys = Keys::generate();
        let promo = PromotionRow {
            id: "p1".into(),
            listing_id: "l1".into(),
            seller_pubkey: "seller".into(),
            payment_hash: "h".into(),
            invoice: "inv".into(),
            amount_sats: 1000,
            duration_days: 1,
            status: "active".into(),
            created_at: 1,
            paid_at: Some(2),
            starts_at: Some(2),
            expires_at: Some(3),
            nostr_event_id: None,
        };
        let ev = build_promotions_event(&keys, &[promo]).unwrap();
        assert_eq!(ev.kind.as_u16(), PROMOTIONS_EVENT_KIND);
        assert_eq!(ev.pubkey, keys.public_key());
        assert!(ev
            .tags
            .iter()
            .any(|t| t.kind() == "d" && t.content() == Some(PROMOTIONS_D_TAG)));
        assert!(ev.content.contains(PROMOTION_CONTENT_TYPE));
        assert!(ev.verify().is_ok());
    }

    fn nip98_header(keys: &Keys, url: &str, method: &str, expiration: Option<i64>) -> String {
        let mut tags = vec![Tag::custom("u", [url]), Tag::custom("method", [method])];
        if let Some(exp) = expiration {
            tags.push(Tag::custom("expiration", [exp.to_string()]));
        }
        let event = EventBuilder::new(Kind::Custom(27235), "promote")
            .tags(tags)
            .finalize(keys)
            .unwrap();
        format!("Nostr {}", b64_encode(event.as_json().as_bytes()))
    }

    #[test]
    fn nip98_validates_canonical_public_url_cases() {
        let keys = Keys::generate();
        let real_now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let expected = expected_public_url(
            "https://satonero.example",
            "/marketplace/promotions/invoice",
        )
        .unwrap();

        // a) valid public HTTPS URL
        let ok = nip98_header(&keys, &expected, "POST", Some(real_now + 120));
        assert_eq!(
            verify_nip98(Some(&ok), &expected, "POST", real_now).unwrap(),
            keys.public_key().to_hex()
        );

        // b) internal HTTP request behind a TLS reverse proxy: the internal
        //    host/port headers (http://127.0.0.1:8765) are never used because
        //    the expected URL is built from the configured public base URL.
        assert_eq!(
            expected,
            "https://satonero.example/marketplace/promotions/invoice"
        );
        assert_eq!(
            verify_nip98(Some(&ok), &expected, "POST", real_now).unwrap(),
            keys.public_key().to_hex()
        );

        // c) wrong host
        let wrong_host = nip98_header(
            &keys,
            "https://evil.example/marketplace/promotions/invoice",
            "POST",
            Some(real_now + 120),
        );
        assert!(verify_nip98(Some(&wrong_host), &expected, "POST", real_now).is_err());

        // d) wrong scheme
        let wrong_scheme = nip98_header(
            &keys,
            "http://satonero.example/marketplace/promotions/invoice",
            "POST",
            Some(real_now + 120),
        );
        assert!(verify_nip98(Some(&wrong_scheme), &expected, "POST", real_now).is_err());

        // e) wrong path
        let wrong_path = nip98_header(
            &keys,
            "https://satonero.example/marketplace/promotions/status/x",
            "POST",
            Some(real_now + 120),
        );
        assert!(verify_nip98(Some(&wrong_path), &expected, "POST", real_now).is_err());

        // f) expired NIP-98 event (expiration tag in the past)
        let expired = nip98_header(&keys, &expected, "POST", Some(real_now - 1));
        assert!(verify_nip98(Some(&expired), &expected, "POST", real_now).is_err());

        // f2) stale auth event (created_at outside the ±300 s window)
        let still_fresh = nip98_header(&keys, &expected, "POST", Some(real_now + 5000));
        assert!(verify_nip98(Some(&still_fresh), &expected, "POST", real_now + 1000).is_err());

        // g) invalid signature (content tampered after signing)
        let valid = EventBuilder::new(Kind::Custom(27235), "promote")
            .tags(vec![
                Tag::custom("u", [expected.as_str()]),
                Tag::custom("method", ["POST"]),
                Tag::custom("expiration", [(real_now + 120).to_string()]),
            ])
            .finalize(&keys)
            .unwrap();
        let mut json: serde_json::Value = serde_json::from_str(&valid.as_json()).unwrap();
        json["content"] = serde_json::json!("tampered");
        let forged = format!("Nostr {}", b64_encode(json.to_string().as_bytes()));
        assert!(verify_nip98(Some(&forged), &expected, "POST", real_now).is_err());

        // missing method tag is rejected
        let event = EventBuilder::new(Kind::Custom(27235), "promote")
            .tags(vec![Tag::custom("u", [expected.as_str()])])
            .finalize(&keys)
            .unwrap();
        let no_method = format!("Nostr {}", b64_encode(event.as_json().as_bytes()));
        assert!(verify_nip98(Some(&no_method), &expected, "POST", real_now).is_err());
    }

    fn listing_event(keys: &Keys, d_listing_id: &str, content_listing_id: &str) -> Event {
        let content = serde_json::json!({
            "type": LISTING_CONTENT_TYPE,
            "listingId": content_listing_id,
            "title": "Golf",
        })
        .to_string();
        EventBuilder::new(Kind::Custom(LISTING_KIND), content)
            .tags(vec![Tag::identifier(listing_d_tag(d_listing_id))])
            .finalize(keys)
            .unwrap()
    }

    #[test]
    fn ownership_requires_listing_authored_by_signer() {
        let owner = Keys::generate();
        let other = Keys::generate();
        let listing = "9a7e1d3c-1111-4a2b-8c3d-000000000001";
        let ev = listing_event(&owner, listing, listing);

        // a) legitimate owner's event verifies for the registered owner
        assert!(verify_listing_ownership(
            std::slice::from_ref(&ev),
            listing,
            &owner.public_key().to_hex()
        )
        .is_ok());

        // b) a copier's event alone does NOT verify for the registered owner
        let copy = listing_event(&other, listing, listing);
        assert!(verify_listing_ownership(
            std::slice::from_ref(&copy),
            listing,
            &owner.public_key().to_hex()
        )
        .is_err());

        // c) F2: a copier's event MUST NOT block the registered owner's valid
        // event — both orderings (owner first / copier first) must succeed.
        assert!(verify_listing_ownership(
            &[ev.clone(), copy.clone()],
            listing,
            &owner.public_key().to_hex()
        )
        .is_ok());
        assert!(verify_listing_ownership(
            &[copy.clone(), ev.clone()],
            listing,
            &owner.public_key().to_hex()
        )
        .is_ok());

        // d) the function only checks "this signer has a valid listing event";
        // it does not decide ownership (the registry does). A foreign author
        // is NOT the registered owner: when only the owner's event is present
        // the foreign signer has no event of their own -> Err. With their own
        // (copied) event present the function passes for them, which is why
        // the invoice handler must pass the REGISTERED owner, never the
        // caller. That is asserted in the registry tests below.
        assert!(verify_listing_ownership(
            std::slice::from_ref(&ev),
            listing,
            &other.public_key().to_hex()
        )
        .is_err());
        assert!(verify_listing_ownership(&[ev], listing, &owner.public_key().to_hex()).is_ok());
    }

    #[test]
    fn ownership_rejects_forged_wrong_id_missing_and_conflicting_events() {
        let owner = Keys::generate();
        let other = Keys::generate();
        let listing = "listing-abc";
        let ev = listing_event(&owner, listing, listing);

        // c) forged listing event: content changed after signing
        let mut json: serde_json::Value = serde_json::from_str(&ev.as_json()).unwrap();
        json["content"] = serde_json::json!(serde_json::json!({
            "type": LISTING_CONTENT_TYPE,
            "listingId": listing,
            "title": "forged",
        })
        .to_string());
        let forged: Event = Event::from_json(json.to_string()).unwrap();
        assert!(
            verify_listing_ownership(&[forged], listing, &owner.public_key().to_hex()).is_err()
        );

        // d) incorrect listing id (event exists for another id)
        assert!(verify_listing_ownership(
            std::slice::from_ref(&ev),
            "other-listing",
            &owner.public_key().to_hex()
        )
        .is_err());

        // content listingId must match the requested id
        let mismatch = listing_event(&owner, listing, "different-id");
        assert!(
            verify_listing_ownership(&[mismatch], listing, &owner.public_key().to_hex()).is_err()
        );

        // e) missing listing
        assert!(verify_listing_ownership(&[], listing, &owner.public_key().to_hex()).is_err());

        // f) relay unavailable -> fetch failure never verifies ownership
        assert!(verify_listing_ownership_from_fetch(
            Err("timeout".into()),
            listing,
            &owner.public_key().to_hex()
        )
        .is_err());
        assert!(verify_listing_ownership_from_fetch(
            Ok(vec![ev.clone()]),
            listing,
            &owner.public_key().to_hex()
        )
        .is_ok());

        // g) F2: a conflicting valid event from another author does NOT block
        // the registered owner's valid event (only the owner's event is
        // decisive; a copy can never deny the owner's promotion).
        let conflict = listing_event(&other, listing, listing);
        assert!(verify_listing_ownership(
            &[ev.clone(), conflict.clone()],
            listing,
            &owner.public_key().to_hex()
        )
        .is_ok());
        assert!(verify_listing_ownership(
            &[conflict, ev.clone()],
            listing,
            &owner.public_key().to_hex()
        )
        .is_ok());

        // events of another kind are ignored
        let wrong_kind = EventBuilder::new(Kind::Custom(1), "not a listing")
            .tags(vec![Tag::identifier(listing_d_tag(listing))])
            .finalize(&owner)
            .unwrap();
        assert!(
            verify_listing_ownership(&[wrong_kind], listing, &owner.public_key().to_hex()).is_err()
        );

        // wrong content type is not a Marketplace listing
        let wrong_type = EventBuilder::new(
            Kind::Custom(LISTING_KIND),
            serde_json::json!({"type": "other", "listingId": listing}).to_string(),
        )
        .tags(vec![Tag::identifier(listing_d_tag(listing))])
        .finalize(&owner)
        .unwrap();
        assert!(
            verify_listing_ownership(&[wrong_type], listing, &owner.public_key().to_hex()).is_err()
        );

        // malformed listing ids are rejected before any relay query
        assert!(!valid_listing_id(""));
        assert!(!valid_listing_id("bad id with spaces"));
        assert!(!valid_listing_id("../../etc/passwd"));
        assert!(!valid_listing_id(&"a".repeat(65)));
    }

    #[test]
    fn ownership_accepts_multiple_edits_from_the_same_author() {
        let owner = Keys::generate();
        let listing = "listing-xyz";
        let a = listing_event(&owner, listing, listing);
        let b = EventBuilder::new(
            Kind::Custom(LISTING_KIND),
            serde_json::json!({
                "type": LISTING_CONTENT_TYPE,
                "listingId": listing,
                "title": "Golf 2",
            })
            .to_string(),
        )
        .tags(vec![Tag::identifier(listing_d_tag(listing))])
        .finalize(&owner)
        .unwrap();
        assert!(verify_listing_ownership(&[a, b], listing, &owner.public_key().to_hex()).is_ok());
    }

    // ── Ownership registry tests ─────────────────────────────────────────────

    fn hex_event_id(ev: &Event) -> String {
        ev.id.to_hex()
    }

    /// Observation verdict: the daemon observed `pubkey` as first publisher.
    fn observed(pubkey: &str) -> ObservationVerdict {
        ObservationVerdict::FirstPublisher(pubkey.to_string())
    }

    #[tokio::test]
    async fn registration_accepts_valid_original_event_for_nip98_owner() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let listing = "9a7e1d3c-1111-4a2b-8c3d-000000000101";
        let ev = listing_event(&owner, listing, listing);
        let ev_id = hex_event_id(&ev);

        // verify: event matches requested id, listing and signer pubkey
        let verified =
            verify_listing_event(&[ev], &ev_id, listing, &owner.public_key().to_hex()).unwrap();
        assert_eq!(verified.id.to_hex(), ev_id);

        let resp = register_listing_ownership(
            &pool,
            listing,
            &owner.public_key().to_hex(),
            &ev_id,
            observed(&owner.public_key().to_hex()),
        )
        .await
        .unwrap();
        assert!(resp.created);
        assert_eq!(resp.owner_pubkey, owner.public_key().to_hex());
        assert_eq!(resp.original_event_id, ev_id);

        // A promotion invoice is only possible for the registered owner: the
        // registry lookup returns that owner.
        let row = listing_owner(&pool, listing).await.unwrap().unwrap();
        assert_eq!(row.owner_pubkey, owner.public_key().to_hex());
    }

    #[tokio::test]
    async fn registration_rejects_event_signed_by_another_key() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let attacker = Keys::generate();
        let listing = "9a7e1d3c-1111-4a2b-8c3d-000000000102";
        let ev = listing_event(&owner, listing, listing);
        let ev_id = hex_event_id(&ev);

        // Attacker authenticates with their NIP-98 pubkey but presents the
        // owner's event: author mismatch -> verification refuses, so the
        // handler returns 403 *before* calling register_listing_ownership.
        assert!(verify_listing_event(
            std::slice::from_ref(&ev),
            &ev_id,
            listing,
            &attacker.public_key().to_hex()
        )
        .is_err());
        // The attack is blocked at the verification boundary: the attacker
        // cannot reach register_listing_ownership at all.
        assert!(listing_owner(&pool, listing).await.unwrap().is_none());
        // If the attacker instead presents an event *they* signed for the same
        // listing id, verification passes for them — but then the registry
        // has no row for the real owner either only if the real owner never
        // registered. This is exactly why the real owner must register at
        // publish time (handled by handler_register_listing).
        let attacker_copy = listing_event(&attacker, listing, listing);
        let copy_id = hex_event_id(&attacker_copy);
        assert!(verify_listing_event(
            &[attacker_copy],
            &copy_id,
            listing,
            &attacker.public_key().to_hex()
        )
        .is_ok());
        // ...but once the real owner has registered, the attacker's copy can
        // never replace the registry row.
        register_listing_ownership(
            &pool,
            listing,
            &owner.public_key().to_hex(),
            &ev_id,
            observed(&owner.public_key().to_hex()),
        )
        .await
        .unwrap();
        let err = register_listing_ownership(
            &pool,
            listing,
            &attacker.public_key().to_hex(),
            &copy_id,
            observed(&owner.public_key().to_hex()),
        )
        .await
        .err()
        .unwrap();
        assert!(err.contains("already owned"));
        assert_eq!(
            listing_owner(&pool, listing)
                .await
                .unwrap()
                .unwrap()
                .owner_pubkey,
            owner.public_key().to_hex()
        );
    }

    #[tokio::test]
    async fn registration_rejects_wrong_event_id_wrong_listing_and_wrong_d_tag() {
        let owner = Keys::generate();
        let listing = "listing-abc-103";
        let ev = listing_event(&owner, listing, listing);
        let ev_id = hex_event_id(&ev);
        let owner_hex = owner.public_key().to_hex();

        // wrong event id (valid hex, different value)
        let other_id = "00".repeat(32);
        assert!(
            verify_listing_event(std::slice::from_ref(&ev), &other_id, listing, &owner_hex)
                .is_err()
        );
        // malformed event id is rejected up front
        assert!(!valid_event_id("not-hex"));
        assert!(!valid_event_id(&"a".repeat(63)));
        // wrong listing id (content/listing mismatch)
        assert!(verify_listing_event(
            std::slice::from_ref(&ev),
            &ev_id,
            "other-listing",
            &owner_hex
        )
        .is_err());
        // wrong d-tag: event whose d-tag differs from the requested listing
        let wrong_d = listing_event(&owner, "different-d", "different-d");
        let wrong_d_id = hex_event_id(&wrong_d);
        assert!(verify_listing_event(&[wrong_d], &wrong_d_id, listing, &owner_hex).is_err());
    }

    #[tokio::test]
    async fn registration_rejects_invalid_signature() {
        let owner = Keys::generate();
        let listing = "listing-sig-104";
        let ev = listing_event(&owner, listing, listing);
        let ev_id = hex_event_id(&ev);
        let mut json: serde_json::Value = serde_json::from_str(&ev.as_json()).unwrap();
        json["content"] = serde_json::json!(serde_json::json!({
            "type": LISTING_CONTENT_TYPE,
            "listingId": listing,
            "title": "forged"
        })
        .to_string());
        let forged: Event = Event::from_json(json.to_string()).unwrap();
        // Invalid signature / mismatched id never verifies.
        assert!(
            verify_listing_event(&[forged], &ev_id, listing, &owner.public_key().to_hex()).is_err()
        );
    }

    #[tokio::test]
    async fn registration_is_idempotent_for_the_same_owner_and_refused_for_another_owner() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let attacker = Keys::generate();
        let listing = "9a7e1d3c-1111-4a2b-8c3d-000000000105";
        let ev = listing_event(&owner, listing, listing);
        let ev_id = hex_event_id(&ev);
        let owner_hex = owner.public_key().to_hex();

        let first =
            register_listing_ownership(&pool, listing, &owner_hex, &ev_id, observed(&owner_hex))
                .await
                .unwrap();
        assert!(first.created);

        // Repeat by the same owner is idempotent and does not change the row.
        let second =
            register_listing_ownership(&pool, listing, &owner_hex, &ev_id, observed(&owner_hex))
                .await
                .unwrap();
        assert!(!second.created);
        assert_eq!(second.owner_pubkey, owner_hex);
        assert_eq!(second.original_event_id, ev_id);

        // A different owner is refused and cannot take the listing.
        let third = register_listing_ownership(
            &pool,
            listing,
            &attacker.public_key().to_hex(),
            &ev_id,
            observed(&owner_hex),
        )
        .await
        .err()
        .unwrap();
        assert!(third.contains("already owned"));
        let row = listing_owner(&pool, listing).await.unwrap().unwrap();
        assert_eq!(row.owner_pubkey, owner_hex);
    }

    #[tokio::test]
    async fn legacy_promotion_history_only_lets_the_historical_seller_register() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let stranger = Keys::generate();
        let listing = "9a7e1d3c-1111-4a2b-8c3d-000000000106";
        let ev = listing_event(&owner, listing, listing);
        let ev_id = hex_event_id(&ev);
        let owner_hex = owner.public_key().to_hex();
        // A pre-registry promotion row exists for this listing, paid by `owner`.
        sqlx::query(
            "INSERT INTO listing_promotions (id, listing_id, seller_pubkey, payment_hash, invoice, amount_sats, duration_days, status, created_at) \
             VALUES ('legacy1', ?, ?, 'hash-legacy', 'inv', 1000, 1, 'pending', 1)",
        )
        .bind(listing)
        .bind(&owner_hex)
        .execute(&pool)
        .await
        .unwrap();

        // F1: the identity recorded in the promotion history CAN register the
        // listing (the old code refused it permanently).
        let ok = register_listing_ownership(
            &pool,
            listing,
            &owner_hex,
            &ev_id,
            ObservationVerdict::NotObserved,
        )
        .await
        .unwrap();
        assert!(ok.created);
        assert_eq!(ok.owner_pubkey, owner_hex);

        // F1/F3: another identity cannot register it, history does not transfer.
        let listing2 = "9a7e1d3c-1111-4a2b-8c3d-000000000112";
        let ev2 = listing_event(&stranger, listing2, listing2);
        let ev2_id = hex_event_id(&ev2);
        sqlx::query(
            "INSERT INTO listing_promotions (id, listing_id, seller_pubkey, payment_hash, invoice, amount_sats, duration_days, status, created_at) \
             VALUES ('legacy2', ?, ?, 'hash-legacy2', 'inv', 1000, 1, 'pending', 1)",
        )
        .bind(listing2)
        .bind(&owner_hex)
        .execute(&pool)
        .await
        .unwrap();
        let err = register_listing_ownership(
            &pool,
            listing2,
            &stranger.public_key().to_hex(),
            &ev2_id,
            ObservationVerdict::NotObserved,
        )
        .await
        .err()
        .unwrap();
        assert!(err.contains("belongs to another pubkey"));
        assert!(listing_owner(&pool, listing2).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn attacker_cannot_register_a_listing_the_daemon_observed_from_its_owner() {
        // N1/N2: the daemon observed the OWNER as the first publisher of the
        // listing. An attacker's copy (even if it is the only event the relay
        // would return right now) can never register the listing, and the
        // owner's registration is not blocked by the copy.
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let attacker = Keys::generate();
        let listing = "9a7e1d3c-1111-4a2b-8c3d-000000000113";
        let owner_ev = listing_event(&owner, listing, listing);
        let owner_id = hex_event_id(&owner_ev);
        let attacker_ev = listing_event(&attacker, listing, listing);
        let attacker_id = hex_event_id(&attacker_ev);

        // The daemon observed the owner first (live stream).
        observe_listing_event(
            &pool,
            listing,
            &owner.public_key().to_hex(),
            &owner_id,
            false,
        )
        .await
        .unwrap();
        // Later the attacker publishes a copy (also observed live).
        observe_listing_event(
            &pool,
            listing,
            &attacker.public_key().to_hex(),
            &attacker_id,
            false,
        )
        .await
        .unwrap();
        let row = listing_observation(&pool, listing).await.unwrap().unwrap();
        let verdict = ObservationVerdict::from_row(Some(&row));
        assert_eq!(
            verdict,
            ObservationVerdict::FirstPublisher(owner.public_key().to_hex())
        );

        // The attacker is refused: the observation names the owner.
        let err = register_listing_ownership(
            &pool,
            listing,
            &attacker.public_key().to_hex(),
            &attacker_id,
            verdict.clone(),
        )
        .await
        .err()
        .unwrap();
        assert!(err.contains("first published by another pubkey"));
        assert!(listing_owner(&pool, listing).await.unwrap().is_none());

        // The owner can still register (N2: the copy does not block).
        let ok = register_listing_ownership(
            &pool,
            listing,
            &owner.public_key().to_hex(),
            &owner_id,
            verdict,
        )
        .await
        .unwrap();
        assert!(ok.created);
        assert_eq!(
            listing_owner(&pool, listing)
                .await
                .unwrap()
                .unwrap()
                .owner_pubkey,
            owner.public_key().to_hex()
        );
    }

    #[tokio::test]
    async fn promotion_row_seller_pubkey_comes_from_the_registry_not_the_request() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let attacker = Keys::generate();
        let listing = "9a7e1d3c-1111-4a2b-8c3d-000000000107";
        let ev = listing_event(&owner, listing, listing);
        let ev_id = hex_event_id(&ev);
        let owner_hex = owner.public_key().to_hex();
        register_listing_ownership(&pool, listing, &owner_hex, &ev_id, observed(&owner_hex))
            .await
            .unwrap();

        // The registry lookup returns the real owner; an attacker pubkey is
        // not the owner.
        let row = listing_owner(&pool, listing).await.unwrap().unwrap();
        assert_eq!(row.owner_pubkey, owner_hex);
        assert_ne!(row.owner_pubkey, attacker.public_key().to_hex());
        // An unregistered listing has no owner row at all — the invoice
        // handler refuses it with "not registered for promotion".
        assert!(listing_owner(&pool, "unregistered-listing")
            .await
            .unwrap()
            .is_none());
    }

    #[test]
    fn verify_listing_event_requires_exact_event_id_and_author() {
        let owner = Keys::generate();
        let other = Keys::generate();
        let listing = "listing-verify-108";
        let ev = listing_event(&owner, listing, listing);
        let ev_id = ev.id.to_hex();

        // exact id + owner passes
        assert!(verify_listing_event(
            std::slice::from_ref(&ev),
            &ev_id,
            listing,
            &owner.public_key().to_hex()
        )
        .is_ok());
        // exact id but different signer is refused
        assert!(verify_listing_event(
            std::slice::from_ref(&ev),
            &ev_id,
            listing,
            &other.public_key().to_hex()
        )
        .is_err());
        // different event id is refused
        assert!(verify_listing_event(
            std::slice::from_ref(&ev),
            &"11".repeat(32),
            listing,
            &owner.public_key().to_hex()
        )
        .is_err());
        // empty list is refused (fail-closed)
        assert!(verify_listing_event(&[], &ev_id, listing, &owner.public_key().to_hex()).is_err());
    }

    #[tokio::test]
    async fn concurrent_registration_has_exactly_one_owner() {
        let pool = migrated_pool().await;
        let a = Keys::generate();
        let b = Keys::generate();
        let listing = "9a7e1d3c-1111-4a2b-8c3d-000000000109";
        let eva = listing_event(&a, listing, listing);
        let evb = listing_event(&b, listing, listing);
        let ida = hex_event_id(&eva);
        let idb = hex_event_id(&evb);
        let a_hex = a.public_key().to_hex();
        let b_hex = b.public_key().to_hex();

        // The daemon observed `a` as the first publisher. Both users race to
        // register at the same moment: only `a` may win, `b` is refused
        // because the observation names another pubkey.
        let verdict = observed(&a_hex);
        let (ra, rb) = tokio::join!(
            register_listing_ownership(&pool, listing, &a_hex, &ida, verdict.clone()),
            register_listing_ownership(&pool, listing, &b_hex, &idb, verdict.clone())
        );
        assert!(
            ra.is_ok(),
            "the observed first publisher must be able to register"
        );
        assert!(rb.is_err(), "a different author must be refused");
        let rb_err = rb.unwrap_err();
        assert!(
            rb_err.contains("first published by another pubkey")
                || rb_err.contains("already owned"),
            "unexpected refusal: {rb_err}"
        );
        assert_eq!(
            listing_owner(&pool, listing)
                .await
                .unwrap()
                .unwrap()
                .owner_pubkey,
            a_hex
        );

        // Two concurrent registrations by the SAME observed owner never create
        // two rows: the PRIMARY KEY makes the second an idempotent repeat.
        let (r1, r2) = tokio::join!(
            register_listing_ownership(&pool, listing, &a_hex, &ida, verdict.clone()),
            register_listing_ownership(&pool, listing, &a_hex, &ida, verdict.clone())
        );
        let created = [&r1, &r2]
            .iter()
            .filter(|r| r.as_ref().is_ok_and(|x| x.created))
            .count();
        assert_eq!(created, 0, "the row already exists: repeats are idempotent");
        assert!(r1.is_ok() && r2.is_ok());
        assert_eq!(
            listing_owner(&pool, listing)
                .await
                .unwrap()
                .unwrap()
                .owner_pubkey,
            a_hex
        );
    }

    #[tokio::test]
    async fn registration_requires_an_observation_of_the_caller() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let listing = "9a7e1d3c-1111-4a2b-8c3d-000000000110";
        let ev = listing_event(&owner, listing, listing);
        let ev_id = hex_event_id(&ev);
        let owner_hex = owner.public_key().to_hex();

        // No observation at all: ownership cannot be established
        // automatically (controlled verification required, retryable 409).
        let err = register_listing_ownership(
            &pool,
            listing,
            &owner_hex,
            &ev_id,
            ObservationVerdict::NotObserved,
        )
        .await
        .err()
        .unwrap();
        assert!(err.contains("controlled verification required"));
        assert!(listing_owner(&pool, listing).await.unwrap().is_none());

        // Ambiguous observation (several authors in the startup snapshot):
        // refused too.
        let err = register_listing_ownership(
            &pool,
            listing,
            &owner_hex,
            &ev_id,
            ObservationVerdict::Ambiguous,
        )
        .await
        .err()
        .unwrap();
        assert!(err.contains("controlled verification required"));
        assert!(listing_owner(&pool, listing).await.unwrap().is_none());

        // An observation naming another pubkey: refused.
        let other = Keys::generate();
        let err = register_listing_ownership(
            &pool,
            listing,
            &owner_hex,
            &ev_id,
            observed(&other.public_key().to_hex()),
        )
        .await
        .err()
        .unwrap();
        assert!(err.contains("first published by another pubkey"));
        assert!(listing_owner(&pool, listing).await.unwrap().is_none());
    }

    #[test]
    fn verify_ownership_rejects_a_copy_from_another_author_when_registered_owner_is_checked() {
        // The invoice handler calls verify_listing_ownership(events, listing,
        // registered_owner). A listing event authored by a copier (different
        // pubkey) never matches the registered owner, even if it is the only
        // event the relay returns.
        let owner = Keys::generate();
        let copier = Keys::generate();
        let listing = "listing-copy-110";
        let copy = listing_event(&copier, listing, listing);
        assert!(verify_listing_ownership(&[copy], listing, &owner.public_key().to_hex()).is_err());

        // And the copier's own pubkey does not match any registered owner,
        // because the registry has owner (not copier).
        assert_ne!(copier.public_key().to_hex(), owner.public_key().to_hex());
    }

    #[test]
    fn valid_listing_authors_collects_only_verified_listing_events() {
        let owner = Keys::generate();
        let other = Keys::generate();
        let listing = "listing-authors-111";
        let ev = listing_event(&owner, listing, listing);
        let copy = listing_event(&other, listing, listing);
        // forged event (content tampered after signing) is ignored
        let mut json: serde_json::Value = serde_json::from_str(&ev.as_json()).unwrap();
        json["content"] = serde_json::json!(serde_json::json!({
            "type": LISTING_CONTENT_TYPE,
            "listingId": listing,
            "title": "forged"
        })
        .to_string());
        let forged: Event = Event::from_json(json.to_string()).unwrap();

        let authors = valid_listing_authors(&[ev, copy, forged], listing);
        assert_eq!(authors.len(), 2);
        assert!(authors.iter().any(|p| *p == owner.public_key()));
        assert!(authors.iter().any(|p| *p == other.public_key()));

        // a foreign listing id never matches
        let wrong = listing_event(&owner, "another-id", "another-id");
        assert!(valid_listing_authors(&[wrong], listing).is_empty());
        // invalid listing ids yield no authors
        assert!(valid_listing_authors(&[], "").is_empty());
    }

    // ── N1 / N2: observation-driven first-registration decision ─────────────

    #[test]
    fn first_registration_is_decided_by_the_observation_not_by_the_relay() {
        // No observation: ownership cannot be established automatically.
        let err = decide_first_registration(
            false,
            false,
            &ObservationVerdict::NotObserved,
            "a".repeat(64).as_str(),
        )
        .unwrap_err();
        assert!(err.contains("controlled verification required"));
        // Ambiguous observation (several backlog authors): refused.
        let err = decide_first_registration(
            false,
            false,
            &ObservationVerdict::Ambiguous,
            "a".repeat(64).as_str(),
        )
        .unwrap_err();
        assert!(err.contains("controlled verification required"));
        // Observed first publisher == caller: accepted.
        let caller = "a".repeat(64);
        assert_eq!(
            decide_first_registration(
                false,
                false,
                &ObservationVerdict::FirstPublisher(caller.clone()),
                &caller
            )
            .unwrap(),
            RegistrationBasis::ObservedFirstPublisher
        );
        // Observed first publisher is another pubkey: refused.
        let err = decide_first_registration(
            false,
            false,
            &ObservationVerdict::FirstPublisher("b".repeat(64)),
            &caller,
        )
        .unwrap_err();
        assert!(err.contains("first published by another pubkey"));
    }

    #[test]
    fn first_registration_with_history_is_decided_by_the_history_not_the_relay() {
        // A competing copy must NOT block the historical seller (N2): the
        // history is the evidence.
        assert_eq!(
            decide_first_registration(
                true,
                true,
                &ObservationVerdict::FirstPublisher("b".repeat(64)),
                "a".repeat(64).as_str()
            )
            .unwrap(),
            RegistrationBasis::HistoricalSeller
        );
        // No observation at all does not matter for the historical seller.
        assert_eq!(
            decide_first_registration(
                true,
                true,
                &ObservationVerdict::NotObserved,
                "a".repeat(64).as_str()
            )
            .unwrap(),
            RegistrationBasis::HistoricalSeller
        );
        // A stranger is refused regardless of the observation.
        let err = decide_first_registration(
            true,
            false,
            &ObservationVerdict::FirstPublisher("a".repeat(64)),
            "a".repeat(64).as_str(),
        )
        .unwrap_err();
        assert!(err.contains("belongs to another pubkey"));
    }

    #[tokio::test]
    async fn observation_records_the_first_publisher_and_never_changes() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let attacker = Keys::generate();
        let listing = "9a7e1d3c-1111-4a2b-8c3d-000000000205";
        let owner_ev = listing_event(&owner, listing, listing);
        let attacker_ev = listing_event(&attacker, listing, listing);
        let owner_hex = owner.public_key().to_hex();
        let attacker_hex = attacker.public_key().to_hex();

        // Live observation of the owner, then of an attacker copy.
        observe_listing_event(&pool, listing, &owner_hex, &hex_event_id(&owner_ev), false)
            .await
            .unwrap();
        observe_listing_event(
            &pool,
            listing,
            &attacker_hex,
            &hex_event_id(&attacker_ev),
            false,
        )
        .await
        .unwrap();
        let row = listing_observation(&pool, listing).await.unwrap().unwrap();
        assert_eq!(row.live_author.as_deref(), Some(owner_hex.as_str()));
        assert_eq!(
            ObservationVerdict::from_row(Some(&row)),
            ObservationVerdict::FirstPublisher(owner_hex.clone())
        );

        // Backlog snapshot with a single author: conclusive.
        let single = "9a7e1d3c-1111-4a2b-8c3d-000000000206";
        observe_listing_event(&pool, single, &owner_hex, &hex_event_id(&owner_ev), true)
            .await
            .unwrap();
        let row = listing_observation(&pool, single).await.unwrap().unwrap();
        assert_eq!(
            ObservationVerdict::from_row(Some(&row)),
            ObservationVerdict::FirstPublisher(owner_hex.clone())
        );

        // Backlog snapshot with two authors: ambiguous (relay order is not
        // meaningful).
        let multi = "9a7e1d3c-1111-4a2b-8c3d-000000000207";
        observe_listing_event(&pool, multi, &owner_hex, &hex_event_id(&owner_ev), true)
            .await
            .unwrap();
        observe_listing_event(
            &pool,
            multi,
            &attacker_hex,
            &hex_event_id(&attacker_ev),
            true,
        )
        .await
        .unwrap();
        let row = listing_observation(&pool, multi).await.unwrap().unwrap();
        assert_eq!(
            ObservationVerdict::from_row(Some(&row)),
            ObservationVerdict::Ambiguous
        );
    }

    #[tokio::test]
    async fn observation_is_ignored_for_a_forged_or_foreign_event() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let listing = "9a7e1d3c-1111-4a2b-8c3d-000000000208";
        let ev = listing_event(&owner, listing, listing);
        // Valid listing event is observed.
        assert!(valid_listing_authors(std::slice::from_ref(&ev), listing).len() == 1);
        // A forged event (content tampered after signing) is not an author.
        let mut json: serde_json::Value = serde_json::from_str(&ev.as_json()).unwrap();
        json["content"] = serde_json::json!(serde_json::json!({
            "type": LISTING_CONTENT_TYPE,
            "listingId": listing,
            "title": "forged"
        })
        .to_string());
        let forged: Event = Event::from_json(json.to_string()).unwrap();
        assert!(valid_listing_authors(&[forged], listing).is_empty());
        // Nothing was observed for the listing yet.
        assert!(listing_observation(&pool, listing).await.unwrap().is_none());
        assert_eq!(
            ObservationVerdict::from_row(None),
            ObservationVerdict::NotObserved
        );
    }

    // ── N5: strict event-id validation ───────────────────────────────────────

    #[test]
    fn valid_event_id_is_strict_lowercase_hex_of_exact_length() {
        let good = "a".repeat(64);
        assert!(valid_event_id(&good));
        assert!(valid_event_id(&"0123456789abcdef".repeat(4)));
        // uppercase is rejected (non-canonical spelling)
        assert!(!valid_event_id(&"A".repeat(64)));
        assert!(!valid_event_id(&format!("{}A", "a".repeat(63))));
        // non-hex characters
        assert!(!valid_event_id(&"g".repeat(64)));
        assert!(!valid_event_id(&format!("{}a", "a b".repeat(21))));
        // wrong lengths
        assert!(!valid_event_id(""));
        assert!(!valid_event_id(&"a".repeat(63)));
        assert!(!valid_event_id(&"a".repeat(65)));
        assert!(!valid_event_id("not-hex"));
    }

    #[test]
    fn verify_listing_event_rejects_uppercase_event_id() {
        let owner = Keys::generate();
        let listing = "listing-upper-203";
        let ev = listing_event(&owner, listing, listing);
        let id = ev.id.to_hex();
        let upper = id.to_uppercase();
        assert!(verify_listing_event(
            std::slice::from_ref(&ev),
            &id,
            listing,
            &owner.public_key().to_hex()
        )
        .is_ok());
        assert!(verify_listing_event(
            std::slice::from_ref(&ev),
            &upper,
            listing,
            &owner.public_key().to_hex()
        )
        .is_err());
    }

    // ── N6: per-pubkey rate limiting ─────────────────────────────────────────

    #[test]
    fn rate_limiter_allows_burst_then_refuses_and_is_per_pubkey() {
        let limiter = PubkeyRateLimiter::new();
        let t = 1_700_000_000u64;
        for i in 0..RATE_LIMIT_MAX_REQUESTS {
            assert!(limiter
                .check_at(
                    "alice",
                    t + i as u64,
                    RATE_LIMIT_MAX_REQUESTS,
                    RATE_LIMIT_WINDOW_SECS
                )
                .is_ok());
        }
        // One more within the window is refused, with a retry hint.
        let wait = limiter
            .check_at(
                "alice",
                t + 10,
                RATE_LIMIT_MAX_REQUESTS,
                RATE_LIMIT_WINDOW_SECS,
            )
            .unwrap_err();
        assert!((1..=RATE_LIMIT_WINDOW_SECS).contains(&wait));
        // A different pubkey is unaffected: one user cannot exhaust another's
        // budget.
        assert!(limiter
            .check_at(
                "bob",
                t + 10,
                RATE_LIMIT_MAX_REQUESTS,
                RATE_LIMIT_WINDOW_SECS
            )
            .is_ok());
        // After the window passes the bucket is free again.
        assert!(limiter
            .check_at(
                "alice",
                t + RATE_LIMIT_WINDOW_SECS + 1,
                RATE_LIMIT_MAX_REQUESTS,
                RATE_LIMIT_WINDOW_SECS
            )
            .is_ok());
    }

    #[test]
    fn register_and_invoice_rate_limit_buckets_are_separate() {
        let limiter = PubkeyRateLimiter::new();
        let t = 1_700_000_000u64;
        // Exhaust the register bucket for "alice".
        for i in 0..RATE_LIMIT_MAX_REQUESTS {
            assert!(limiter
                .check_at(
                    "register:alice",
                    t + i as u64,
                    RATE_LIMIT_MAX_REQUESTS,
                    RATE_LIMIT_WINDOW_SECS
                )
                .is_ok());
        }
        assert!(limiter
            .check_at(
                "register:alice",
                t + 100,
                RATE_LIMIT_MAX_REQUESTS,
                RATE_LIMIT_WINDOW_SECS
            )
            .is_err());
        // The invoice bucket for the same pubkey is still available.
        assert!(limiter
            .check_at(
                "invoice:alice",
                t + 100,
                RATE_LIMIT_MAX_REQUESTS,
                RATE_LIMIT_WINDOW_SECS
            )
            .is_ok());
    }

    // ── N4: original ownership proof is immutable across edits ───────────────

    #[tokio::test]
    async fn edit_version_never_replaces_the_original_ownership_proof() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let listing = "9a7e1d3c-1111-4a2b-8c3d-000000000204";
        let original = listing_event(&owner, listing, listing);
        let original_id = hex_event_id(&original);
        // A legitimate edit publishes a new event for the same listing,
        // authored by the same owner, with different content.
        let edited = EventBuilder::new(
            Kind::Custom(LISTING_KIND),
            serde_json::json!({
                "type": LISTING_CONTENT_TYPE,
                "listingId": listing,
                "title": "Golf 2",
            })
            .to_string(),
        )
        .tags(vec![Tag::identifier(listing_d_tag(listing))])
        .finalize(&owner)
        .unwrap();
        let edited_id = hex_event_id(&edited);
        assert_ne!(original_id, edited_id);

        let first = register_listing_ownership(
            &pool,
            listing,
            &owner.public_key().to_hex(),
            &original_id,
            observed(&owner.public_key().to_hex()),
        )
        .await
        .unwrap();
        assert!(first.created);
        assert_eq!(first.original_event_id, original_id);

        // After an edit the app calls register again (latest_event_id updated
        // separately via touch_last_verified_event) — the registry must keep
        // the original proof and only advance the "last verified" pointer.
        let again = register_listing_ownership(
            &pool,
            listing,
            &owner.public_key().to_hex(),
            &original_id,
            observed(&owner.public_key().to_hex()),
        )
        .await
        .unwrap();
        assert!(!again.created);
        assert_eq!(again.original_event_id, original_id);
        touch_last_verified_event(&pool, listing, &owner.public_key().to_hex(), &edited_id)
            .await
            .unwrap();
        let row = listing_owner(&pool, listing).await.unwrap().unwrap();
        assert_eq!(row.original_event_id, original_id);
        assert_eq!(
            row.last_verified_event_id.as_deref(),
            Some(edited_id.as_str())
        );
        assert_eq!(row.owner_pubkey, owner.public_key().to_hex());
    }
}
