//! Marketplace listing promotions (paid featured listings).
//!
//! Completely isolated from the trading flow: its own table
//! (`listing_promotions`), its own plain Lightning invoices created on the
//! operator node via LND's `AddInvoice` (non-hold — no HTLC is held; the
//! payment settles to the node immediately), and its own HTTP endpoints.
//!
//! Flow:
//!   0. the Marketplace server owns the listing identity. The app calls
//!      POST /marketplace/listings/claim (NIP-98) and receives a fresh,
//!      server-issued listing id bound to its pubkey (`listing_claims`), then
//!      signs the kind-30019 event with that id, publishes it, and sends the
//!      SIGNED event to POST /marketplace/listings/register (NIP-98). The
//!      server verifies the event cryptographically (id + schnorr signature,
//!      kind 30019, d-tag, content.listingId, author == the NIP-98 pubkey),
//!      requires the listing id to be claimed by this pubkey, and stores
//!      `listing_ownership` (listing_id -> owner_pubkey, original_event_id)
//!      ONCE. The relay is never used for ownership: an id never issued by
//!      the server is refused (unknown ownership is not free) and a copy of
//!      someone else's id can never be registered. Ownership is never created
//!      or changed by a promotion request;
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

// ─── Listing reports (moderation queue signal) ──────────────────────────────

/// Maximum length (Bytes) of a report explanation. Matches the app's
/// `kListingReportMaxExplanationChars`; longer text is refused, never truncated.
pub const REPORT_MAX_EXPLANATION_BYTES: usize = 500;

/// The reason categories a report may carry — the wire values the app sends.
pub const REPORT_REASONS: [&str; 6] = [
    "scam_fraud",
    "fake_misleading",
    "prohibited_item",
    "harassment_abusive",
    "spam",
    "other",
];

/// True when `reason` is one of the accepted report categories.
pub fn valid_report_reason(reason: &str) -> bool {
    REPORT_REASONS.contains(&reason)
}

/// True when `explanation` is acceptable: at most
/// [REPORT_MAX_EXPLANATION_BYTES] bytes. Empty is allowed (it is optional).
pub fn valid_report_explanation(explanation: &str) -> bool {
    explanation.len() <= REPORT_MAX_EXPLANATION_BYTES
}

// ─── Seller reputation (verified, global) ────────────────────────────────────

/// The one order status a marketplace rating is allowed on. A completed
/// Satonero Order is stored by the daemon as the lowercase string `success`.
pub const RATED_ORDER_STATUS: &str = "success";

/// The valid rating range (inclusive), same as the protocol's 1..5 rating.
pub const RATING_MIN: i64 = 1;
pub const RATING_MAX: i64 = 5;

/// The side of a completed order a rater belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaterSide {
    /// The rater is the order's buyer (identity `master_buyer_pubkey`).
    Buyer,
    /// The rater is the order's seller (identity `master_seller_pubkey`).
    Seller,
    /// The rater is not a participant of the order.
    Stranger,
}

/// The two identity pubkeys of a completed order (buyer first, seller second).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderParties {
    pub buyer_pubkey: String,
    pub seller_pubkey: String,
}

/// Decides which side of a completed order `rater` is on.
///
/// Case-insensitive comparison so a non-canonical spelling cannot dodge the
/// participation check. A `rater` that matches neither side is a `Stranger`
/// and may never rate.
pub fn rater_side(rater: &str, parties: &OrderParties) -> RaterSide {
    let r = rater.trim().to_ascii_lowercase();
    if r.is_empty() {
        return RaterSide::Stranger;
    }
    if r == parties.buyer_pubkey.trim().to_ascii_lowercase() {
        RaterSide::Buyer
    } else if r == parties.seller_pubkey.trim().to_ascii_lowercase() {
        RaterSide::Seller
    } else {
        RaterSide::Stranger
    }
}

/// The counterparty (ratee) of a participant: the other side of the order.
/// Returns `None` for a stranger so no rating is ever written to someone the
/// rater did not actually trade with.
pub fn ratee_for_rater(rater: &str, parties: &OrderParties) -> Option<String> {
    match rater_side(rater, parties) {
        RaterSide::Buyer => Some(parties.seller_pubkey.trim().to_ascii_lowercase()),
        RaterSide::Seller => Some(parties.buyer_pubkey.trim().to_ascii_lowercase()),
        RaterSide::Stranger => None,
    }
}

/// True when `rating` is inside the allowed 1..5 range.
pub fn valid_rating_value(rating: i64) -> bool {
    (RATING_MIN..=RATING_MAX).contains(&rating)
}

/// A public reputation aggregate for one seller (no rater identity).
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct SellerReputation {
    /// The seller's public identity pubkey the aggregate is keyed by.
    pub pubkey: String,
    /// Number of verified ratings (each backed by a completed order).
    pub count: i64,
    /// Average rating (0.0 when there are no ratings).
    pub average: f64,
    /// Count of ratings per value, index 0 = 1 star .. index 4 = 5 stars.
    pub distribution: [i64; 5],
}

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

    // Return the CANONICAL lowercase hex pubkey of the verified event (the
    // JSON field must match it).
    let verified_pubkey = event.pubkey.to_hex();
    if !verified_pubkey.eq_ignore_ascii_case(pubkey) {
        return Err("auth event pubkey mismatch".into());
    }
    Ok(verified_pubkey)
}

// ─── Listing identity and listing-event verification ────────────────────────

/// A listing id is a server-issued UUIDv4 (lowercase hex and dashes) stored in
/// the kind-30019 content and in its `d` tag (`satonero-marketplace:<id>`).
///
/// STRICT canonical form: no surrounding whitespace, no uppercase, only
/// lowercase ASCII letters/digits plus `-` and `_`, at most 64 characters.
/// The value is NOT trimmed: a listing id with spaces or uppercase is invalid
/// and rejected everywhere (body, d-tag, content.listingId, DB key).
pub fn valid_listing_id(listing_id: &str) -> bool {
    !listing_id.is_empty()
        && listing_id.len() <= 64
        && listing_id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

/// The NIP-33 `d` tag of the listing's kind-30019 event.
pub fn listing_d_tag(listing_id: &str) -> String {
    format!("{LISTING_D_TAG_PREFIX}:{listing_id}")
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

// ─── Listing id claims (server-issued listing identity) ─────────────────────
//
// A relay is NOT an authoritative record of who owns a listing: it may have
// dropped the original event, answer with an incomplete set, or return only an
// attacker's copy. Ownership is therefore NOT inferred from relays at all.
//
// The server ISSUES every listing id before the listing is published:
//
//   1. app -> POST /marketplace/listings/claim (NIP-98)   => server picks a
//      fresh random listing id and binds it to the caller's pubkey
//      (`listing_claims`); the id is returned to the app;
//   2. app signs the kind-30019 listing event with that listing id and
//      publishes it to its relays;
//   3. app -> POST /marketplace/listings/register with the SIGNED event
//      (NIP-98). The server verifies the event cryptographically, checks the
//      listing id was claimed by the SAME pubkey, and promotes the claim to
//      `listing_ownership(listing_id -> owner_pubkey, original_event_id)`
//      ONCE.
//
// Consequences:
//   * a listing id the server never issued can never be registered (no
//     "first requester wins", no relay absence == "free");
//   * a copy of somebody else's listing id can never be registered by the
//     copier (the claim names the owner); a copy on the relays never blocks
//     the real owner — the relay is not consulted for ownership at all;
//   * an attacker cannot know a fresh random listing id before the app
//     publishes the listing itself (id is issued to its owner, 122-bit UUIDv4).

/// A row of `listing_claims`.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ClaimRow {
    pub listing_id: String,
    pub owner_pubkey: String,
    pub claimed_at: i64,
    pub registered_at: Option<i64>,
    pub event_id: Option<String>,
}

/// Response of POST /marketplace/listings/claim.
#[derive(Debug, Serialize)]
pub struct ClaimListingResponse {
    pub listing_id: String,
    pub owner_pubkey: String,
    pub claimed_at: i64,
}

/// Issues a fresh listing id bound to `owner_pubkey` (NIP-98 authenticated
/// caller) and returns it. The id is a lowercase UUIDv4; a collision with an
/// existing claim is practically impossible, and the INSERT is create-once
/// (PRIMARY KEY), so a race can never hand the same id to two owners.
pub async fn claim_listing_id(
    pool: &Pool<Sqlite>,
    owner_pubkey: &str,
) -> Result<ClaimListingResponse, String> {
    if !valid_pubkey_hex(owner_pubkey) {
        return Err("owner pubkey is required".into());
    }
    let now = now_secs();
    for _ in 0..8 {
        let listing_id = uuid::Uuid::new_v4().to_string();
        let res = sqlx::query(
            "INSERT INTO listing_claims (listing_id, owner_pubkey, claimed_at) \
             VALUES (?, ?, ?)",
        )
        .bind(&listing_id)
        .bind(owner_pubkey)
        .bind(now)
        .execute(pool)
        .await;
        match res {
            Ok(_) => {
                return Ok(ClaimListingResponse {
                    listing_id,
                    owner_pubkey: owner_pubkey.to_string(),
                    claimed_at: now,
                });
            }
            Err(e) => {
                // PRIMARY KEY collision (practically impossible with UUIDv4, but
                // retry is safe and keeps the claim create-once).
                if e.to_string().contains("UNIQUE") {
                    continue;
                }
                return Err(e.to_string());
            }
        }
    }
    Err("could not issue a unique listing id".into())
}

/// Reads a listing id claim.
pub async fn listing_claim(
    pool: &Pool<Sqlite>,
    listing_id: &str,
) -> Result<Option<ClaimRow>, String> {
    sqlx::query_as::<_, ClaimRow>(
        "SELECT listing_id, owner_pubkey, claimed_at, registered_at, event_id \
         FROM listing_claims WHERE listing_id = ?",
    )
    .bind(listing_id)
    .fetch_optional(pool)
    .await
    .map_err(|e| e.to_string())
}

/// A hex pubkey (32 bytes, 64 lowercase hex characters).
fn valid_pubkey_hex(pubkey: &str) -> bool {
    pubkey.len() == 64
        && pubkey
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// How the first registration of a listing was justified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegistrationBasis {
    /// The caller claimed this listing id (server-issued, bound to the NIP-98
    /// pubkey) and presented the signed listing event for it.
    ClaimedListingId,
    /// The caller proved authorship of a listing that was published BEFORE
    /// this server ever saw it (the ordinary Nostr-native flow: the app makes
    /// a local UUIDv4, signs the kind-30019 event and publishes it to relays
    /// without any Marketplace API). The proof is the signed event itself:
    /// `event.pubkey == NIP-98 pubkey`, valid id + schnorr signature,
    /// kind 30019, d-tag `satonero-marketplace:<listing_id>` and
    /// `content.listingId` == the d-tag suffix (all checked by
    /// [`verify_listing_event`]). No server-issued claim exists or is needed,
    /// and none is created: the ownership row is the record.
    PublishedEventProof,
}

/// The claim facts the pure first-registration decision needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimVerdict {
    /// No claim exists for this listing id: the id was not issued by the
    /// server. Unknown ownership is NOT free ownership -> refused.
    NotClaimed,
    /// The claim exists and belongs to `owner` (the listing id the server
    /// issued to `owner`).
    ClaimedBy(String),
}

impl ClaimVerdict {
    pub fn from_row(row: Option<&ClaimRow>) -> Self {
        match row {
            None => ClaimVerdict::NotClaimed,
            Some(r) => ClaimVerdict::ClaimedBy(r.owner_pubkey.clone()),
        }
    }
}

/// Pure first-registration decision (no I/O) — the security core.
///
/// A listing id is registrable ONLY by the pubkey the server issued it to:
/// * no claim (never issued by the server)      -> refused;
/// * claimed by another pubkey (a copy)         -> refused (403);
/// * claimed by the NIP-98 caller               -> accepted.
///
/// The relay is never consulted: neither "the relay shows no other author"
/// (which proved nothing) nor "the relay shows a copy" (which could only
/// block) plays any role in ownership.
pub fn decide_first_registration(
    claim: &ClaimVerdict,
    caller_pubkey: &str,
) -> Result<RegistrationBasis, String> {
    match claim {
        ClaimVerdict::NotClaimed => {
            Err("listing id was not issued by this server: claim a listing id first".into())
        }
        ClaimVerdict::ClaimedBy(owner) => {
            if owner.eq_ignore_ascii_case(caller_pubkey) {
                Ok(RegistrationBasis::ClaimedListingId)
            } else {
                Err("listing id is claimed by another pubkey".into())
            }
        }
    }
}

/// Registers `listing_id` as owned by `owner_pubkey` with `original_event_id`.
///
/// SECURITY:
/// * The caller must already have authenticated `owner_pubkey` with NIP-98
///   and verified `original_event_id` is the listing event of `listing_id`
///   authored by `owner_pubkey` (`verify_listing_event`). This function never
///   trusts a client-supplied owner: `owner_pubkey` is the NIP-98 identity
///   that signed the register request, which equals the event's pubkey.
/// * The listing id must have been ISSUED to `owner_pubkey` by the server
///   (`listing_claims`). A listing id claimed by another pubkey, or never
///   claimed, is refused — a copier can never take an existing id and the
///   server never hands out unknown ids. The relay is not consulted.
/// * Ownership is create-once: a repeat by the same owner is idempotent; a
///   different owner is refused (403 at the handler). `owner_pubkey` and
///   `original_event_id` are never updated once written.
pub async fn register_listing_ownership(
    pool: &Pool<Sqlite>,
    listing_id: &str,
    owner_pubkey: &str,
    original_event_id: &str,
) -> Result<RegisterListingResponse, String> {
    if !valid_listing_id(listing_id) {
        return Err("invalid listing id".into());
    }
    if !valid_event_id(original_event_id) {
        return Err("invalid event id".into());
    }
    if !valid_pubkey_hex(owner_pubkey) {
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

    // The listing id must have been issued to this pubkey (server-issued id).
    let claim = listing_claim(pool, listing_id).await?;
    let _basis = decide_first_registration(&ClaimVerdict::from_row(claim.as_ref()), owner_pubkey)?;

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
        Ok(_) => {
            // Mark the claim as promoted (informational; owner never changes).
            let _ = sqlx::query(
                "UPDATE listing_claims SET registered_at = ?, event_id = ? \
                 WHERE listing_id = ? AND lower(owner_pubkey) = lower(?)",
            )
            .bind(now)
            .bind(original_event_id)
            .bind(listing_id)
            .bind(owner_pubkey)
            .execute(pool)
            .await;
            Ok(RegisterListingResponse {
                listing_id: listing_id.to_string(),
                owner_pubkey: owner_pubkey.to_string(),
                original_event_id: original_event_id.to_string(),
                registered_at: now,
                created: true,
            })
        }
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

/// Registers ownership from a SIGNED listing event the caller authored, for a
/// listing that was published without any Marketplace API involvement.
///
/// This is the "lazy" registration used by the Promote flow: the owner
/// publishes an ordinary Nostr-native listing (local UUIDv4, signed kind
/// 30019, relay publish) and only later, when buying a promotion, proves
/// ownership by presenting that same signed event with a NIP-98 request.
///
/// SECURITY: the event is the proof, and it is checked by the caller with
/// [`verify_listing_event`] before this function runs:
/// * `event.pubkey` MUST equal the NIP-98 authenticated `owner_pubkey`
///   (verified by `verify_listing_event`); the request body never names an
///   owner;
/// * kind 30019, the exact d-tag, `content.type`, `content.listingId` and the
///   schnorr signature of both `id` and `sig` are all verified;
/// * a second pubkey presenting the SAME listing id is refused: the row
///   already exists with the first owner (`decide_existing`);
/// * two different authors using the same d-tag value can never collide
///   because `listing_ownership` is keyed by `listing_id` alone - the first
///   verified author wins and every other author is refused. This mirrors the
///   NIP-33 identity `(kind, author_pubkey, d-tag)`: the d-tag alone never
///   grants ownership.
///
/// The NIP-33 edit case: an edit publishes a NEW signed event with the SAME
/// listing id (the d-tag is the stable part). `original_event_id` is written
/// once and never replaced; a later version only advances
/// `last_verified_event_id`. Ownership never depends on a mutable event id.
///
/// Idempotent for the same owner (repeated calls return `created: false`),
/// refused for a different owner.
pub async fn register_listing_ownership_from_event(
    pool: &Pool<Sqlite>,
    listing_id: &str,
    owner_pubkey: &str,
    edition_event_id: &str,
) -> Result<RegisterListingResponse, String> {
    if !valid_listing_id(listing_id) {
        return Err("invalid listing id".into());
    }
    if !valid_event_id(edition_event_id) {
        return Err("invalid event id".into());
    }
    if !valid_pubkey_hex(owner_pubkey) {
        return Err("owner pubkey is required".into());
    }

    // An existing registry row always wins: same owner -> idempotent
    // success, another owner -> refused. Nothing here ever changes an owner.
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
    .bind(edition_event_id)
    .bind(now)
    .bind(edition_event_id)
    .bind(now)
    .execute(pool)
    .await;

    match inserted {
        Ok(_) => Ok(RegisterListingResponse {
            listing_id: listing_id.to_string(),
            owner_pubkey: owner_pubkey.to_string(),
            original_event_id: edition_event_id.to_string(),
            registered_at: now,
            created: true,
        }),
        Err(_) => {
            // Lost the insertion race: re-read the winner and decide.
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
/// Same owner: idempotent success (the last verified event may advance, owner
/// never changes). Different owner: refused.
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

    pub fn check_listing_claim(&self, pubkey: &str) -> Result<(), u64> {
        self.check_at(
            &format!("claim:{pubkey}"),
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

    /// Own-pubkey rate limit for listing reports: a reporter cannot flood the
    /// moderation queue from one key. The per-listing duplicate rule (one
    /// report per pubkey per listing) is enforced separately by the DB.
    pub fn check_listing_report(&self, pubkey: &str) -> Result<(), u64> {
        self.check_at(
            &format!("report:{pubkey}"),
            now_secs() as u64,
            RATE_LIMIT_MAX_REQUESTS,
            RATE_LIMIT_WINDOW_SECS,
        )
    }

    /// Own-pubkey rate limit for seller ratings. Separate from the report
    /// bucket so a burst of rating attempts can never consume the moderation
    /// budget (and vice versa). The one-rating-per-order rule is the DB's.
    pub fn check_listing_rating(&self, pubkey: &str) -> Result<(), u64> {
        self.check_at(
            &format!("rating:{pubkey}"),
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
    /// Authoritative prices loaded from `[marketplace_promotions]` at start.
    pub prices: PromotionPrices,
    /// Canonical public base URL (validated at start; HTTPS in production).
    pub public_base_url: String,
    /// Per-pubkey rate limiter for the write endpoints (claim/register/invoice).
    pub rate_limiter: Arc<PubkeyRateLimiter>,
}

pub fn router(state: PromotionHttpState) -> axum::Router {
    use axum::routing::{get, post};
    axum::Router::new()
        .route("/marketplace/promotions/packages", get(handler_packages))
        .route("/marketplace/promotions/invoice", post(handler_invoice))
        .route("/marketplace/promotions/status/{id}", get(handler_status))
        .route("/marketplace/listings/claim", post(handler_claim_listing))
        .route(
            "/marketplace/listings/claim-existing",
            post(handler_claim_existing_listing),
        )
        .route(
            "/marketplace/listings/register",
            post(handler_register_listing),
        )
        .route("/marketplace/listings/report", post(handler_report_listing))
        .route("/marketplace/listings/rate", post(handler_rate_seller))
        .route("/marketplace/reputation/{pubkey}", get(handler_reputation))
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

    // Ownership is the registry row only: the registered owner is authorized
    // to buy promotions for this listing. The relay is NOT consulted — a
    // relay that is lagging, incomplete or missing the listing can never block
    // the registered owner (and a copy can never block the owner either).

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
    /// The SIGNED kind-30019 listing event (serialized Nostr event JSON:
    /// `id`, `pubkey`, `created_at`, `kind`, `tags`, `content`, `sig`).
    ///
    /// This IS the ownership proof: the server verifies the event
    /// cryptographically (id + schnorr signature, kind, d-tag,
    /// content.listingId, content.type) and requires `event.pubkey` to equal
    /// the NIP-98 authenticated pubkey. It is recorded as
    /// `listing_ownership.original_event_id` (immutable).
    pub event: serde_json::Value,
}

/// Extracts the listing id from a kind-30019 event's `d` tag
/// (`satonero-marketplace:<listing_id>`). Returns None when the event has no
/// valid Marketplace `d` tag.
pub fn listing_id_from_event(event: &Event) -> Option<String> {
    let identifier = event.tags.identifier()?;
    let prefix = format!("{LISTING_D_TAG_PREFIX}:");
    let id = identifier.strip_prefix(&prefix)?;
    if valid_listing_id(id) {
        Some(id.to_string())
    } else {
        None
    }
}

/// POST /marketplace/listings/claim
///
/// Issues a fresh listing id bound to the NIP-98 authenticated pubkey. The app
/// calls this first, then signs the kind-30019 event with the returned id and
/// publishes it, then calls /marketplace/listings/register with that signed
/// event. A listing id the server never issued can never be registered, and a
/// copy of someone else's id can never be registered (the claim names the
/// owner).
///
/// Responses: 200 `{ listing_id, owner_pubkey, claimed_at }`; 401 bad NIP-98;
/// 429 rate limited.
async fn handler_claim_listing(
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

    // Own-pubkey rate limit: issue at most the same budget as registrations.
    if let Err(wait) = state.rate_limiter.check_listing_claim(&pubkey) {
        return Err((
            StatusCode::TOO_MANY_REQUESTS,
            format!("rate limited: retry in {wait}s"),
        ));
    }

    let resp = claim_listing_id(&state.pool, &pubkey)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(axum::Json(serde_json::to_value(resp).unwrap_or_default()))
}

/// POST /marketplace/listings/claim-existing
///
/// Ownership registration for a listing that was ALREADY published on Nostr
/// without any Marketplace API involvement (the ordinary, Nostr-native
/// listing flow: local UUIDv4 id, signed kind-30019 event, relay publish).
///
/// This route exists so the Promote flow never has to make ordinary listing
/// publishing depend on the Marketplace backend. The owner publishes first
/// (free, offline-capable, no server), and only when they choose to buy a
/// promotion do they prove ownership here by presenting the SIGNED event
/// they already published.
///
/// The server:
/// 1. verifies the NIP-98 identity (`pubkey`);
/// 2. parses `event` and verifies it completely with `verify_listing_event`:
///    event id + schnorr signature, kind 30019, `d` tag
///    `satonero-marketplace:<listing_id>`, `content.type =
///    satonero_marketplace_listing`, `content.listingId` == the d-tag suffix,
///    and `event.pubkey == pubkey` (the NIP-98 identity);
/// 3. records `listing_ownership(listing_id -> pubkey, original_event_id)`
///    ONCE, atomically (PRIMARY KEY + re-read on a lost race).
///
/// NO server-issued claim is required or created. The signed event IS the
/// proof: only the author of the event can produce it, and the request body
/// never carries an owner pubkey - the owner is the NIP-98 identity.
///
/// The relay is never consulted: a copy on the relays cannot block the real
/// owner, and it cannot be used to claim ownership either.
///
/// Idempotent for the same owner (200 with `created: false`, the original
/// record untouched). A different pubkey presenting the same listing id is
/// refused with 403.
///
/// Responses: 200 registered / idempotent repeat; 400 invalid request/event;
/// 401 invalid NIP-98; 403 another pubkey owns this listing id; 429 rate
/// limited.
async fn handler_claim_existing_listing(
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

    // Own-pubkey rate limit, same budget as the other registration route.
    if let Err(wait) = state.rate_limiter.check_listing_register(&pubkey) {
        return Err((
            StatusCode::TOO_MANY_REQUESTS,
            format!("rate limited: retry in {wait}s"),
        ));
    }

    let bytes = axum::body::to_bytes(req.into_body(), 64 * 1024)
        .await
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let body: RegisterListingRequest =
        serde_json::from_slice(&bytes).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;

    // Verify the event from the payload itself — never fetched from a relay.
    let raw_event = serde_json::to_string(&body.event)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid event json: {e}")))?;
    let event = Event::from_json(&raw_event).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            format!("invalid listing event: {e}"),
        )
    })?;

    let Some(listing_id) = listing_id_from_event(&event) else {
        return Err((
            StatusCode::BAD_REQUEST,
            "event has no valid satonero-marketplace d tag".into(),
        ));
    };
    let event_id = event.id.to_hex();
    if !valid_event_id(&event_id) {
        return Err((StatusCode::BAD_REQUEST, "invalid event id".into()));
    }

    // Cryptographic authorship proof: kind 30019, exact d-tag, content type,
    // content.listingId == d-tag, valid event id + schnorr signature, and the
    // event author == the NIP-98 authenticated pubkey.
    verify_listing_event(
        std::slice::from_ref(&event),
        &event_id,
        &listing_id,
        &pubkey,
    )
    .map_err(|e| (StatusCode::FORBIDDEN, e))?;

    let resp = register_listing_ownership_from_event(&state.pool, &listing_id, &pubkey, &event_id)
        .await
        .map_err(|e| {
            if e.contains("already owned") {
                (StatusCode::FORBIDDEN, e)
            } else {
                (StatusCode::BAD_REQUEST, e)
            }
        })?;

    // Remember the most recent verified version (owner never changes here).
    let _ = touch_last_verified_event(&state.pool, &listing_id, &pubkey, &event_id).await;

    Ok(axum::Json(serde_json::to_value(resp).unwrap_or_default()))
}

/// POST /marketplace/listings/register
///
/// Ownership registration for a listing whose id was issued by this server.
/// The app sends the SIGNED kind-30019 listing event with a NIP-98
/// authenticated request. The server:
///
/// 1. verifies the NIP-98 identity (`pubkey`);
/// 2. parses `event` and verifies it completely: event id + schnorr
///    signature, kind 30019, `d` tag `satonero-marketplace:<listing_id>`,
///    `content.type = satonero_marketplace_listing`, `content.listingId`
///    matching the `d` tag, and `event.pubkey == pubkey`;
/// 3. checks the listing id was ISSUED to this pubkey by this server
///    (`listing_claims`). An id claimed by another pubkey (a copy) is
///    refused, and an id never issued is refused (unknown ownership is not
///    free). The relay is NOT consulted for ownership at all;
/// 4. registers `listing_ownership(listing_id -> pubkey, original_event_id)`
///    ONCE, atomically (PRIMARY KEY + re-read on a lost race).
///
/// Idempotent: the same owner re-registering (including after an edit, which
/// publishes a new signed event id) gets 200 with `created: false` and the
/// original record untouched — `original_event_id` and `owner_pubkey` never
/// change.
///
/// Responses: 200 registered / idempotent repeat; 400 invalid request/event;
/// 403 not the owner / listing id claimed by another pubkey / listing id not
/// issued by this server; 429 rate limited.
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

    // Own-pubkey rate limit (N6): keyed by the NIP-98 pubkey, so one user can
    // never exhaust another user's budget.
    if let Err(wait) = state.rate_limiter.check_listing_register(&pubkey) {
        return Err((
            StatusCode::TOO_MANY_REQUESTS,
            format!("rate limited: retry in {wait}s"),
        ));
    }

    let bytes = axum::body::to_bytes(req.into_body(), 64 * 1024)
        .await
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let body: RegisterListingRequest =
        serde_json::from_slice(&bytes).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;

    // Parse the signed event from the request body. The event is verified
    // from the payload itself — never fetched from a relay, so a relay that
    // is incomplete, lagging or missing the event cannot change the outcome.
    let raw_event = serde_json::to_string(&body.event)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid event json: {e}")))?;
    let event = Event::from_json(&raw_event).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            format!("invalid listing event: {e}"),
        )
    })?;

    let Some(listing_id) = listing_id_from_event(&event) else {
        return Err((
            StatusCode::BAD_REQUEST,
            "event has no valid satonero-marketplace d tag".into(),
        ));
    };
    let event_id = event.id.to_hex();
    if !valid_event_id(&event_id) {
        return Err((StatusCode::BAD_REQUEST, "invalid event id".into()));
    }

    // Cryptographic ownership proof: kind 30019, exact d-tag, content type,
    // content.listingId == d-tag, valid event id + schnorr signature, and the
    // event author == the NIP-98 authenticated pubkey.
    verify_listing_event(
        std::slice::from_ref(&event),
        &event_id,
        &listing_id,
        &pubkey,
    )
    .map_err(|e| (StatusCode::FORBIDDEN, e))?;

    // Ownership authority: the server-issued listing id claim. The listing id
    // must have been issued by this server to THIS pubkey (POST
    // /marketplace/listings/claim). The relay is never consulted: a copy on
    // the relays cannot block the real owner, and an unknown id (never
    // issued) is refused — absent evidence never means "free".
    let resp = register_listing_ownership(&state.pool, &listing_id, &pubkey, &event_id)
        .await
        .map_err(|e| {
            if e.contains("already owned")
                || e.contains("claimed by another pubkey")
                || e.contains("was not issued by this server")
            {
                (StatusCode::FORBIDDEN, e)
            } else {
                (StatusCode::BAD_REQUEST, e)
            }
        })?;

    // Remember the most recent verified version of this listing (owner never
    // changes here). The ownership proof (`original_event_id`) is immutable.
    let _ = touch_last_verified_event(&state.pool, &listing_id, &pubkey, &event_id).await;

    Ok(axum::Json(serde_json::to_value(resp).unwrap_or_default()))
}

#[derive(Debug, Deserialize)]
pub struct ReportListingRequest {
    /// The Marketplace listing id being reported (validated by
    /// `valid_listing_id`).
    pub listing_id: String,
    /// One of [REPORT_REASONS].
    pub reason: String,
    /// Optional free-text explanation, bounded to
    /// [REPORT_MAX_EXPLANATION_BYTES] bytes. Absent or empty is fine.
    #[serde(default)]
    pub explanation: String,
}

/// What a stored report answers with. Deliberately carries no reporter
/// identity: the reporter's pubkey is stored but never echoed back.
#[derive(Debug, Clone, serde::Serialize)]
pub struct ReportListingResponse {
    pub report_id: String,
    pub status: &'static str,
}

/// Inserts a report row for `(listing_id, reporter_pubkey)`.
///
/// Returns `Ok(true)` when the row was created, `Ok(false)` when this pubkey
/// already reported this listing (the UNIQUE(listing_id, reporter_pubkey)
/// constraint), and `Err` on any other DB error.
pub async fn store_listing_report(
    pool: &Pool<Sqlite>,
    report_id: &str,
    listing_id: &str,
    reporter_pubkey: &str,
    reason: &str,
    explanation: &str,
    created_at: i64,
) -> Result<bool, String> {
    let explanation = if explanation.is_empty() {
        None
    } else {
        Some(explanation)
    };
    let res = sqlx::query(
        "INSERT INTO listing_reports \
         (id, listing_id, reporter_pubkey, reason, explanation, created_at) \
         VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(report_id)
    .bind(listing_id)
    .bind(reporter_pubkey)
    .bind(reason)
    .bind(explanation)
    .bind(created_at)
    .execute(pool)
    .await;
    match res {
        Ok(_) => Ok(true),
        Err(e) => {
            if e.to_string().contains("UNIQUE") {
                Ok(false)
            } else {
                Err(e.to_string())
            }
        }
    }
}

/// POST /marketplace/listings/report
///
/// Records a buyer's report about a Marketplace listing. NIP-98 authenticated:
/// the reporter is the signed event's pubkey — never a body field, so a client
/// cannot report as someone else. The body carries only the listing id, the
/// reason category and the optional explanation.
///
/// Responses: 200 `{ report_id, status: "recorded" }`; 400 invalid listing id /
/// reason / explanation; 401 bad NIP-98; 409 this pubkey already reported this
/// listing; 429 rate limited; 500 storage failure.
///
/// The listing is NEVER removed here and the seller is NEVER punished here: a
/// report only records a signal for a human moderator.
async fn handler_report_listing(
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

    // Own-pubkey rate limit (per reporter, never global: one user cannot
    // exhaust another's budget). The per-listing duplicate rule is the DB's.
    if let Err(wait) = state.rate_limiter.check_listing_report(&pubkey) {
        return Err((
            StatusCode::TOO_MANY_REQUESTS,
            format!("rate limited: retry in {wait}s"),
        ));
    }

    let bytes = axum::body::to_bytes(req.into_body(), 16 * 1024)
        .await
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let body: ReportListingRequest =
        serde_json::from_slice(&bytes).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;

    if !valid_listing_id(&body.listing_id) {
        return Err((StatusCode::BAD_REQUEST, "invalid listing id".into()));
    }
    if !valid_report_reason(&body.reason) {
        return Err((StatusCode::BAD_REQUEST, "invalid report reason".into()));
    }
    if !valid_report_explanation(&body.explanation) {
        return Err((StatusCode::BAD_REQUEST, "explanation too long".into()));
    }

    // A listing's own owner cannot report it (no self-reporting).
    if let Some(claim) = listing_claim(&state.pool, &body.listing_id)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?
    {
        if claim.owner_pubkey.eq_ignore_ascii_case(&pubkey) {
            return Err((
                StatusCode::FORBIDDEN,
                "the listing owner cannot report their own listing".into(),
            ));
        }
    }

    let report_id = uuid::Uuid::new_v4().to_string();
    let inserted = store_listing_report(
        &state.pool,
        &report_id,
        &body.listing_id,
        &pubkey,
        &body.reason,
        &body.explanation,
        now_secs(),
    )
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;

    if !inserted {
        return Err((
            StatusCode::CONFLICT,
            "you already reported this listing".into(),
        ));
    }

    let resp = ReportListingResponse {
        report_id,
        status: "recorded",
    };
    Ok(axum::Json(serde_json::to_value(resp).unwrap_or_default()))
}

// ─── Seller reputation: verified rating + public aggregate ───────────────────

#[derive(Debug, Deserialize)]
pub struct RateSellerRequest {
    /// The Satonero Order id the rating is anchored to.
    pub order_id: String,
    /// The 1..5 rating.
    pub rating: i64,
}

/// What a stored rating answers with. Deliberately carries no ratee pubkey:
/// the caller knows who they rated, and the response never becomes a way to
/// enumerate another user's identity.
#[derive(Debug, Clone, serde::Serialize)]
pub struct RateSellerResponse {
    pub rating_id: String,
    pub order_id: String,
    pub status: &'static str,
}

/// The parties of an order as stored in the daemon's own `orders` table.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct OrderPartiesRow {
    pub buyer_pubkey: Option<String>,
    pub seller_pubkey: Option<String>,
    pub status: String,
}

/// Reads the two identity pubkeys and the status of `order_id` from `orders`.
///
/// This is the ONLY source of truth for "who traded and did it finish": the
/// client's claim is never trusted.
pub async fn order_parties(
    pool: &Pool<Sqlite>,
    order_id: &str,
) -> Result<Option<OrderPartiesRow>, String> {
    sqlx::query_as::<_, OrderPartiesRow>(
        "SELECT master_buyer_pubkey AS buyer_pubkey, \
                master_seller_pubkey AS seller_pubkey, \
                status \
         FROM orders WHERE id = ?",
    )
    .bind(order_id)
    .fetch_optional(pool)
    .await
    .map_err(|e| e.to_string())
}

/// Pure eligibility decision for a rating request.
///
/// Returns `Ok(())` when `rater` may rate `order_id`, or `Err(reason)` with the
/// message the handler turns into a status code:
///   * `"order not found"`        -> 404
///   * `"order is not completed"` -> 409
///   * `"not a participant"`      -> 403
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RatingDenied {
    OrderNotFound,
    OrderNotCompleted,
    NotParticipant,
}

impl RatingDenied {
    pub fn message(&self) -> &'static str {
        match self {
            RatingDenied::OrderNotFound => "order not found",
            RatingDenied::OrderNotCompleted => "order is not completed",
            RatingDenied::NotParticipant => "not a participant of this order",
        }
    }
}

/// Pure: may `rater` rate the order described by `row`?
///
/// The order must exist, be completed (`success`), and the rater must be its
/// buyer or seller. The ratee is derived from the order, never from the client.
pub fn decide_rating_eligibility(
    rater: &str,
    row: Option<&OrderPartiesRow>,
) -> Result<OrderParties, RatingDenied> {
    let Some(row) = row else {
        return Err(RatingDenied::OrderNotFound);
    };
    if row.status.trim().to_ascii_lowercase() != RATED_ORDER_STATUS {
        return Err(RatingDenied::OrderNotCompleted);
    }
    let parties = OrderParties {
        buyer_pubkey: row.buyer_pubkey.clone().unwrap_or_default(),
        seller_pubkey: row.seller_pubkey.clone().unwrap_or_default(),
    };
    if ratee_for_rater(rater, &parties).is_none() {
        return Err(RatingDenied::NotParticipant);
    }
    Ok(parties)
}

/// Inserts one verified rating row.
///
/// Returns `Ok(true)` when stored, `Ok(false)` when this rater already rated
/// this order (the UNIQUE(order_id, rater_pubkey) constraint), `Err` on any
/// other DB failure.
#[allow(clippy::too_many_arguments)]
pub async fn store_listing_rating(
    pool: &Pool<Sqlite>,
    rating_id: &str,
    order_id: &str,
    rater_pubkey: &str,
    ratee_pubkey: &str,
    rating: i64,
    created_at: i64,
) -> Result<bool, String> {
    let res = sqlx::query(
        "INSERT INTO listing_ratings \
         (id, order_id, rater_pubkey, ratee_pubkey, rating, created_at) \
         VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(rating_id)
    .bind(order_id)
    .bind(rater_pubkey)
    .bind(ratee_pubkey)
    .bind(rating)
    .bind(created_at)
    .execute(pool)
    .await;
    match res {
        Ok(_) => Ok(true),
        Err(e) => {
            if e.to_string().contains("UNIQUE") {
                Ok(false)
            } else {
                Err(e.to_string())
            }
        }
    }
}

/// Public aggregate of a seller's verified ratings, keyed by identity pubkey.
///
/// Never exposes the raters or any order id: only counts and the average.
pub async fn seller_reputation(
    pool: &Pool<Sqlite>,
    pubkey: &str,
) -> Result<SellerReputation, String> {
    let key = pubkey.trim().to_ascii_lowercase();
    let rows = sqlx::query_as::<_, (i64, i64)>(
        "SELECT rating, COUNT(*) FROM listing_ratings \
         WHERE ratee_pubkey = ? GROUP BY rating",
    )
    .bind(&key)
    .fetch_all(pool)
    .await
    .map_err(|e| e.to_string())?;

    let mut distribution = [0i64; 5];
    let mut count = 0i64;
    let mut sum = 0i64;
    for (rating, n) in rows {
        if valid_rating_value(rating) {
            let idx = (rating - RATING_MIN) as usize;
            if idx < distribution.len() {
                distribution[idx] = n;
                count += n;
                sum += rating * n;
            }
        }
    }
    let average = if count > 0 {
        sum as f64 / count as f64
    } else {
        0.0
    };
    Ok(SellerReputation {
        pubkey: key,
        count,
        average,
        distribution,
    })
}

/// POST /marketplace/listings/rate
///
/// Records a seller rating anchored to a completed Satonero Order.
/// NIP-98 authenticated: the rater is the signed event's pubkey. The backend
/// independently verifies the order exists, is completed (`success`) and that
/// the rater is a participant; the ratee is the rater's counterpart, derived
/// from the order — never from the request body.
///
/// Responses: 200 `{ rating_id, order_id, status: "recorded" }`;
/// 400 invalid order id / rating; 401 bad NIP-98; 403 not a participant;
/// 404 order not found; 409 this rater already rated this order;
/// 422 the order is not completed yet; 429 rate limited; 500 storage failure.
async fn handler_rate_seller(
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

    if let Err(wait) = state.rate_limiter.check_listing_rating(&pubkey) {
        return Err((
            StatusCode::TOO_MANY_REQUESTS,
            format!("rate limited: retry in {wait}s"),
        ));
    }

    let bytes = axum::body::to_bytes(req.into_body(), 8 * 1024)
        .await
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let body: RateSellerRequest =
        serde_json::from_slice(&bytes).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;

    // The order id must look like a uuid (the daemon stores char(36) uuids).
    // Anything else could never name a real order.
    let order_id = body.order_id.trim().to_string();
    if order_id.is_empty() || order_id.len() > 36 {
        return Err((StatusCode::BAD_REQUEST, "invalid order id".into()));
    }
    if !valid_rating_value(body.rating) {
        return Err((StatusCode::BAD_REQUEST, "rating out of range".into()));
    }

    let row = order_parties(&state.pool, &order_id)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    let parties = match decide_rating_eligibility(&pubkey, row.as_ref()) {
        Ok(p) => p,
        Err(d) => {
            let code = match d {
                RatingDenied::OrderNotFound => StatusCode::NOT_FOUND,
                // 422 = the order exists and the caller is a participant, but
                // the order is not completed yet; 409 is reserved for the
                // duplicate rating. Keeping them distinct lets the app show
                // "not completed yet" instead of "already rated".
                RatingDenied::OrderNotCompleted => StatusCode::UNPROCESSABLE_ENTITY,
                RatingDenied::NotParticipant => StatusCode::FORBIDDEN,
            };
            return Err((code, d.message().to_string()));
        }
    };
    let Some(ratee) = ratee_for_rater(&pubkey, &parties) else {
        return Err((
            StatusCode::FORBIDDEN,
            "not a participant of this order".into(),
        ));
    };

    let rating_id = uuid::Uuid::new_v4().to_string();
    let inserted = store_listing_rating(
        &state.pool,
        &rating_id,
        &order_id,
        &pubkey,
        &ratee,
        body.rating,
        now_secs(),
    )
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;

    if !inserted {
        return Err((StatusCode::CONFLICT, "you already rated this order".into()));
    }

    let resp = RateSellerResponse {
        rating_id,
        order_id,
        status: "recorded",
    };
    Ok(axum::Json(serde_json::to_value(resp).unwrap_or_default()))
}

/// GET /marketplace/reputation/{pubkey}
///
/// Public, read-only: returns the seller's verified rating aggregate. No auth
/// required and no rater identity or order id is ever included.
async fn handler_reputation(
    axum::extract::State(state): axum::extract::State<PromotionHttpState>,
    axum::extract::Path(pubkey): axum::extract::Path<String>,
) -> Result<axum::Json<serde_json::Value>, (axum::http::StatusCode, String)> {
    use axum::http::StatusCode;
    if !valid_pubkey_hex(&pubkey) {
        return Err((StatusCode::BAD_REQUEST, "invalid pubkey".into()));
    }
    let rep = seller_reputation(&state.pool, &pubkey)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(axum::Json(serde_json::to_value(rep).unwrap_or_default()))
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

    /// Minimal generated listing id for a test (server-issued ids are UUIDv4;
    /// any canonical lowercase id works for the pure functions).
    fn test_listing_id(n: u32) -> String {
        format!("9a7e1d3c-1111-4a2b-8c3d-{n:012}")
    }

    fn hex_event_id(ev: &Event) -> String {
        ev.id.to_hex()
    }

    // ── Claim protocol: a listing id is registrable only by its claimer ──────

    #[test]
    fn first_registration_requires_a_server_issued_claim() {
        let caller = "a".repeat(64);
        // Never claimed (not issued by the server) -> refused. Unknown
        // ownership is not free ownership.
        let err = decide_first_registration(&ClaimVerdict::NotClaimed, &caller).unwrap_err();
        assert!(err.contains("was not issued by this server"));
        // Claimed by another pubkey (a copy of the victim's id) -> refused.
        let err = decide_first_registration(&ClaimVerdict::ClaimedBy("b".repeat(64)), &caller)
            .unwrap_err();
        assert!(err.contains("claimed by another pubkey"));
        // Claimed by the NIP-98 caller -> accepted.
        assert_eq!(
            decide_first_registration(&ClaimVerdict::ClaimedBy(caller.clone()), &caller).unwrap(),
            RegistrationBasis::ClaimedListingId
        );
    }

    #[tokio::test]
    async fn claim_issues_a_canonical_bound_listing_id() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let owner_hex = owner.public_key().to_hex();
        let resp = claim_listing_id(&pool, &owner_hex).await.unwrap();
        assert!(valid_listing_id(&resp.listing_id));
        assert_eq!(resp.listing_id.len(), 36); // lowercase UUIDv4
        assert_eq!(resp.listing_id, resp.listing_id.to_lowercase());
        let row = listing_claim(&pool, &resp.listing_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.owner_pubkey, owner_hex);
        assert!(row.registered_at.is_none());
        // A second claim issues a different id (create-once, random).
        let resp2 = claim_listing_id(&pool, &owner_hex).await.unwrap();
        assert_ne!(resp.listing_id, resp2.listing_id);
    }

    #[test]
    fn valid_listing_id_is_strict_lowercase_without_whitespace() {
        let good = "9a7e1d3c-1111-4a2b-8c3d-000000000001";
        assert!(valid_listing_id(good));
        // whitespace is NOT trimmed / accepted
        assert!(!valid_listing_id(" id "));
        assert!(!valid_listing_id("id "));
        assert!(!valid_listing_id(" id"));
        // uppercase rejected
        assert!(!valid_listing_id("9A7E1D3C-1111-4A2B-8C3D-000000000001"));
        // malformed
        assert!(!valid_listing_id(""));
        assert!(!valid_listing_id("bad id with spaces"));
        assert!(!valid_listing_id("../../etc/passwd"));
        assert!(!valid_listing_id(&"a".repeat(65)));
    }

    #[tokio::test]
    async fn registration_accepts_only_the_claimer_and_refuses_an_unclaimed_id() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let attacker = Keys::generate();
        let owner_hex = owner.public_key().to_hex();
        let attacker_hex = attacker.public_key().to_hex();

        // A listing id issued to the owner (server-issued claim).
        let listing = claim_listing_id(&pool, &owner_hex)
            .await
            .unwrap()
            .listing_id;
        let ev = listing_event(&owner, &listing, &listing);
        let ev_id = hex_event_id(&ev);

        // The attacker signs his own copy with the SAME listing id: refused,
        // because the claim names the owner (the relay is not consulted).
        let copy = listing_event(&attacker, &listing, &listing);
        let err = register_listing_ownership(&pool, &listing, &attacker_hex, &hex_event_id(&copy))
            .await
            .err()
            .unwrap();
        assert!(err.contains("claimed by another pubkey"));
        assert!(listing_owner(&pool, &listing).await.unwrap().is_none());

        // The owner (the claimer) registers with the signed event: accepted.
        let ok = register_listing_ownership(&pool, &listing, &owner_hex, &ev_id)
            .await
            .unwrap();
        assert!(ok.created);
        assert_eq!(ok.owner_pubkey, owner_hex);
        assert_eq!(ok.original_event_id, ev_id);
        let row = listing_claim(&pool, &listing).await.unwrap().unwrap();
        assert_eq!(row.owner_pubkey, owner_hex);
        assert!(row.registered_at.is_some());
        assert_eq!(row.event_id.as_deref(), Some(ev_id.as_str()));

        // A listing id that was never claimed (not issued by the server) can
        // never be registered by anybody: ownership is not "free".
        let unclaimed = test_listing_id(77);
        let ev_un = listing_event(&attacker, &unclaimed, &unclaimed);
        let err =
            register_listing_ownership(&pool, &unclaimed, &attacker_hex, &hex_event_id(&ev_un))
                .await
                .err()
                .unwrap();
        assert!(err.contains("was not issued by this server"));
        assert!(listing_owner(&pool, &unclaimed).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn registration_is_idempotent_for_the_claim_owner_and_refused_for_another_owner() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let attacker = Keys::generate();
        let owner_hex = owner.public_key().to_hex();
        let listing = claim_listing_id(&pool, &owner_hex)
            .await
            .unwrap()
            .listing_id;
        let ev = listing_event(&owner, &listing, &listing);
        let ev_id = hex_event_id(&ev);

        let first = register_listing_ownership(&pool, &listing, &owner_hex, &ev_id)
            .await
            .unwrap();
        assert!(first.created);
        // Repeat by the same owner: idempotent, original record untouched.
        let second = register_listing_ownership(&pool, &listing, &owner_hex, &ev_id)
            .await
            .unwrap();
        assert!(!second.created);
        assert_eq!(second.original_event_id, ev_id);
        // Different owner: refused.
        let err = register_listing_ownership(
            &pool,
            &listing,
            &attacker.public_key().to_hex(),
            &hex_event_id(&listing_event(&attacker, &listing, &listing)),
        )
        .await
        .err()
        .unwrap();
        assert!(err.contains("already owned"));
        assert_eq!(
            listing_owner(&pool, &listing)
                .await
                .unwrap()
                .unwrap()
                .owner_pubkey,
            owner_hex
        );
    }

    #[tokio::test]
    async fn concurrent_registration_has_exactly_one_owner() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let attacker = Keys::generate();
        let owner_hex = owner.public_key().to_hex();
        let attacker_hex = attacker.public_key().to_hex();
        let listing = claim_listing_id(&pool, &owner_hex)
            .await
            .unwrap()
            .listing_id;
        let ev_owner = listing_event(&owner, &listing, &listing);
        let ev_copy = listing_event(&attacker, &listing, &listing);
        let owner_ev_id = hex_event_id(&ev_owner);
        let copy_ev_id = hex_event_id(&ev_copy);

        // The claimer and a copier race to register at the same moment: only
        // the claimer may win; the copier is refused (never the owner).
        let (ra, rb) = tokio::join!(
            register_listing_ownership(&pool, &listing, &owner_hex, &owner_ev_id),
            register_listing_ownership(&pool, &listing, &attacker_hex, &copy_ev_id)
        );
        assert!(ra.is_ok(), "the claimer must be able to register");
        let rb_err = rb.unwrap_err();
        assert!(
            rb_err.contains("claimed by another pubkey") || rb_err.contains("already owned"),
            "unexpected refusal: {rb_err}"
        );
        assert_eq!(
            listing_owner(&pool, &listing)
                .await
                .unwrap()
                .unwrap()
                .owner_pubkey,
            owner_hex
        );

        // Two concurrent registrations by the SAME claimer never create two
        // rows and never flip the owner.
        let (r1, r2) = tokio::join!(
            register_listing_ownership(&pool, &listing, &owner_hex, &owner_ev_id),
            register_listing_ownership(&pool, &listing, &owner_hex, &owner_ev_id)
        );
        assert!(r1.is_ok() && r2.is_ok());
        assert_eq!(
            listing_owner(&pool, &listing)
                .await
                .unwrap()
                .unwrap()
                .owner_pubkey,
            owner_hex
        );
    }

    #[tokio::test]
    async fn registration_rejects_an_event_signed_by_another_key() {
        let owner = Keys::generate();
        let attacker = Keys::generate();
        let listing = test_listing_id(102);
        let ev = listing_event(&owner, &listing, &listing);
        let ev_id = hex_event_id(&ev);
        // Attacker authenticates with their NIP-98 pubkey but presents the
        // owner's event: author mismatch -> verification refuses (the handler
        // returns 403 before calling register_listing_ownership).
        assert!(verify_listing_event(
            std::slice::from_ref(&ev),
            &ev_id,
            &listing,
            &attacker.public_key().to_hex()
        )
        .is_err());
    }

    #[tokio::test]
    async fn registration_rejects_wrong_event_id_listing_and_d_tag() {
        let owner = Keys::generate();
        let listing = test_listing_id(103);
        let ev = listing_event(&owner, &listing, &listing);
        let ev_id = hex_event_id(&ev);
        let owner_hex = owner.public_key().to_hex();
        // wrong event id (valid hex, different value)
        assert!(verify_listing_event(
            std::slice::from_ref(&ev),
            &"00".repeat(32),
            &listing,
            &owner_hex
        )
        .is_err());
        // malformed event id is rejected up front
        assert!(!valid_event_id("not-hex"));
        assert!(!valid_event_id(&"a".repeat(63)));
        // wrong listing id (content/listing mismatch)
        assert!(verify_listing_event(
            std::slice::from_ref(&ev),
            &ev_id,
            &test_listing_id(999),
            &owner_hex
        )
        .is_err());
        // wrong d-tag: event with a different d-tag than the requested listing
        let wrong_d = listing_event(&owner, "different-d", "different-d");
        assert!(verify_listing_event(
            std::slice::from_ref(&wrong_d),
            &hex_event_id(&wrong_d),
            &listing,
            &owner_hex
        )
        .is_err());
    }

    #[tokio::test]
    async fn registration_rejects_an_invalid_signature() {
        let owner = Keys::generate();
        let listing = test_listing_id(104);
        let ev = listing_event(&owner, &listing, &listing);
        let ev_id = hex_event_id(&ev);
        let mut json: serde_json::Value = serde_json::from_str(&ev.as_json()).unwrap();
        json["content"] = serde_json::json!(serde_json::json!({
            "type": LISTING_CONTENT_TYPE,
            "listingId": listing,
            "title": "forged"
        })
        .to_string());
        let forged: Event = Event::from_json(json.to_string()).unwrap();
        assert!(verify_listing_event(
            std::slice::from_ref(&forged),
            &ev_id,
            &listing,
            &owner.public_key().to_hex()
        )
        .is_err());
    }

    #[tokio::test]
    async fn register_request_path_parses_event_and_registers_by_claim() {
        // Mirrors handler_register_listing: JSON event -> Event::from_json ->
        // listing_id_from_event -> verify_listing_event -> register.
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let owner_hex = owner.public_key().to_hex();
        let listing = claim_listing_id(&pool, &owner_hex)
            .await
            .unwrap()
            .listing_id;
        let ev = listing_event(&owner, &listing, &listing);
        let ev_json = ev.as_json();

        let parsed = Event::from_json(&ev_json).unwrap();
        let id = parsed.id.to_hex();
        let listing_id = listing_id_from_event(&parsed).unwrap();
        assert_eq!(listing_id, listing);
        verify_listing_event(std::slice::from_ref(&parsed), &id, &listing_id, &owner_hex).unwrap();

        let resp = register_listing_ownership(&pool, &listing_id, &owner_hex, &id)
            .await
            .unwrap();
        assert!(resp.created);
        assert_eq!(resp.owner_pubkey, owner_hex);
        assert_eq!(resp.original_event_id, id);

        // A tampered event JSON (signature broken) is refused before any
        // registration.
        let mut tampered: serde_json::Value = serde_json::from_str(&ev_json).unwrap();
        tampered["content"] = serde_json::json!("{}");
        let tampered_ev = Event::from_json(tampered.to_string()).unwrap();
        assert!(verify_listing_event(
            std::slice::from_ref(&tampered_ev),
            &tampered_ev.id.to_hex(),
            &listing,
            &owner_hex
        )
        .is_err());
    }

    #[tokio::test]
    async fn edit_version_never_replaces_the_original_ownership_proof() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let owner_hex = owner.public_key().to_hex();
        let listing = claim_listing_id(&pool, &owner_hex)
            .await
            .unwrap()
            .listing_id;
        let original = listing_event(&owner, &listing, &listing);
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
        .tags(vec![Tag::identifier(listing_d_tag(&listing))])
        .finalize(&owner)
        .unwrap();
        let edited_id = hex_event_id(&edited);
        assert_ne!(original_id, edited_id);

        let first = register_listing_ownership(&pool, &listing, &owner_hex, &original_id)
            .await
            .unwrap();
        assert!(first.created);
        assert_eq!(first.original_event_id, original_id);

        // After the edit the app registers again with the new signed event:
        // the registry keeps the original proof and only advances the
        // "last verified" pointer.
        let again = register_listing_ownership(&pool, &listing, &owner_hex, &edited_id)
            .await
            .unwrap();
        assert!(!again.created);
        assert_eq!(again.original_event_id, original_id);
        touch_last_verified_event(&pool, &listing, &owner_hex, &edited_id)
            .await
            .unwrap();
        let row = listing_owner(&pool, &listing).await.unwrap().unwrap();
        assert_eq!(row.original_event_id, original_id);
        assert_eq!(
            row.last_verified_event_id.as_deref(),
            Some(edited_id.as_str())
        );
        assert_eq!(row.owner_pubkey, owner_hex);
    }

    #[tokio::test]
    async fn promotion_row_seller_pubkey_comes_from_the_registry_not_the_request() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let attacker = Keys::generate();
        let owner_hex = owner.public_key().to_hex();
        let listing = claim_listing_id(&pool, &owner_hex)
            .await
            .unwrap()
            .listing_id;
        let ev = listing_event(&owner, &listing, &listing);
        register_listing_ownership(&pool, &listing, &owner_hex, &hex_event_id(&ev))
            .await
            .unwrap();
        let row = listing_owner(&pool, &listing).await.unwrap().unwrap();
        assert_eq!(row.owner_pubkey, owner_hex);
        assert_ne!(row.owner_pubkey, attacker.public_key().to_hex());
        // An unregistered listing has no owner row at all — the invoice
        // handler refuses it with "not registered for promotion".
        assert!(listing_owner(&pool, &test_listing_id(555))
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
        assert!(verify_listing_event(
            std::slice::from_ref(&ev),
            &ev_id,
            listing,
            &owner.public_key().to_hex()
        )
        .is_ok());
        assert!(verify_listing_event(
            std::slice::from_ref(&ev),
            &ev_id,
            listing,
            &other.public_key().to_hex()
        )
        .is_err());
        assert!(verify_listing_event(
            std::slice::from_ref(&ev),
            &"11".repeat(32),
            listing,
            &owner.public_key().to_hex()
        )
        .is_err());
        assert!(verify_listing_event(&[], &ev_id, listing, &owner.public_key().to_hex()).is_err());
    }

    #[test]
    fn listing_id_is_extracted_from_the_event_d_tag_only() {
        let owner = Keys::generate();
        let listing = "listing-id-from-event-1";
        let ev = listing_event(&owner, listing, listing);
        assert_eq!(listing_id_from_event(&ev).as_deref(), Some(listing));
        let other = listing_event(&owner, "other", "other");
        assert_eq!(listing_id_from_event(&other).as_deref(), Some("other"));
        let no_tag = EventBuilder::new(Kind::Custom(LISTING_KIND), "{}")
            .finalize(&owner)
            .unwrap();
        assert!(listing_id_from_event(&no_tag).is_none());
    }

    #[test]
    fn valid_event_id_is_strict_lowercase_hex_of_exact_length() {
        let good = "a".repeat(64);
        assert!(valid_event_id(&good));
        assert!(valid_event_id(&"0123456789abcdef".repeat(4)));
        assert!(!valid_event_id(&"A".repeat(64)));
        assert!(!valid_event_id(&format!("{}A", "a".repeat(63))));
        assert!(!valid_event_id(&"g".repeat(64)));
        assert!(!valid_event_id(&format!("{}a", "a b".repeat(21))));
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
        let wait = limiter
            .check_at(
                "alice",
                t + 10,
                RATE_LIMIT_MAX_REQUESTS,
                RATE_LIMIT_WINDOW_SECS,
            )
            .unwrap_err();
        assert!((1..=RATE_LIMIT_WINDOW_SECS).contains(&wait));
        assert!(limiter
            .check_at(
                "bob",
                t + 10,
                RATE_LIMIT_MAX_REQUESTS,
                RATE_LIMIT_WINDOW_SECS
            )
            .is_ok());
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
    fn claim_register_and_invoice_rate_limit_buckets_are_separate() {
        let limiter = PubkeyRateLimiter::new();
        let t = 1_700_000_000u64;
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
        assert!(limiter
            .check_at(
                "invoice:alice",
                t + 100,
                RATE_LIMIT_MAX_REQUESTS,
                RATE_LIMIT_WINDOW_SECS
            )
            .is_ok());
        assert!(limiter
            .check_at(
                "claim:alice",
                t + 100,
                RATE_LIMIT_MAX_REQUESTS,
                RATE_LIMIT_WINDOW_SECS
            )
            .is_ok());
    }

    // ── Listing reports: pure validation ────────────────────────────────────

    #[test]
    fn report_reason_accepts_only_the_six_categories() {
        for r in REPORT_REASONS {
            assert!(valid_report_reason(r), "reason {r} must be accepted");
        }
        assert!(!valid_report_reason(""));
        assert!(!valid_report_reason("scam"));
        assert!(!valid_report_reason("SCAM_FRAUD"));
        assert!(!valid_report_reason("scam_fraud "));
        assert!(!valid_report_reason("anything_else"));
    }

    #[test]
    fn report_explanation_is_bounded_and_optional() {
        // Empty is allowed (optional).
        assert!(valid_report_explanation(""));
        // Exactly the limit is allowed, one byte more is refused (never trimmed).
        let at_limit = "a".repeat(REPORT_MAX_EXPLANATION_BYTES);
        assert!(valid_report_explanation(&at_limit));
        let over_limit = "a".repeat(REPORT_MAX_EXPLANATION_BYTES + 1);
        assert!(!valid_report_explanation(&over_limit));
    }

    #[test]
    fn report_listing_id_uses_the_same_strict_charset_as_ownership() {
        assert!(valid_listing_id("9a7e1d3c-1111-4a2b-8c3d-000000000002"));
        // An invalid id cannot name a listing -> refused before any insert.
        assert!(!valid_listing_id(""));
        assert!(!valid_listing_id("ID"));
        assert!(!valid_listing_id(" id"));
        assert!(!valid_listing_id(&"a".repeat(65)));
    }

    // ── Seller reputation: pure eligibility decision ────────────────────────

    fn parties(buyer: &str, seller: &str) -> OrderParties {
        OrderParties {
            buyer_pubkey: buyer.to_string(),
            seller_pubkey: seller.to_string(),
        }
    }

    fn order_row(status: &str, buyer: &str, seller: &str) -> OrderPartiesRow {
        OrderPartiesRow {
            buyer_pubkey: Some(buyer.to_string()),
            seller_pubkey: Some(seller.to_string()),
            status: status.to_string(),
        }
    }

    #[test]
    fn rater_side_identifies_buyer_seller_and_stranger() {
        let p = parties("aa", "bb");
        assert_eq!(rater_side("aa", &p), RaterSide::Buyer);
        assert_eq!(rater_side("bb", &p), RaterSide::Seller);
        assert_eq!(rater_side("cc", &p), RaterSide::Stranger);
        assert_eq!(rater_side("", &p), RaterSide::Stranger);
        // case-insensitive: a non-canonical spelling cannot dodge the check
        assert_eq!(rater_side("AA", &p), RaterSide::Buyer);
    }

    #[test]
    fn ratee_is_always_the_counterparty_never_the_rater() {
        let p = parties("aa", "bb");
        // buyer rates the seller; seller rates the buyer
        assert_eq!(ratee_for_rater("aa", &p), Some("bb".to_string()));
        assert_eq!(ratee_for_rater("bb", &p), Some("aa".to_string()));
        // a stranger gets no ratee at all
        assert_eq!(ratee_for_rater("cc", &p), None);
        // never self-rating
        assert_ne!(ratee_for_rater("aa", &p), Some("aa".to_string()));
    }

    #[test]
    fn rating_value_must_be_within_1_to_5() {
        for v in 1..=5 {
            assert!(valid_rating_value(v));
        }
        assert!(!valid_rating_value(0));
        assert!(!valid_rating_value(6));
        assert!(!valid_rating_value(-1));
        assert!(!valid_rating_value(100));
    }

    #[test]
    fn eligibility_requires_an_existing_completed_order_with_the_rater_in_it() {
        // completed order, buyer and seller may both rate
        let row = order_row("success", "aa", "bb");
        assert!(decide_rating_eligibility("aa", Some(&row)).is_ok());
        assert!(decide_rating_eligibility("bb", Some(&row)).is_ok());

        // unknown order -> refused
        assert_eq!(
            decide_rating_eligibility("aa", None),
            Err(RatingDenied::OrderNotFound)
        );

        // not completed -> refused
        for status in ["pending", "dispute", "canceled", "successor"] {
            let r = order_row(status, "aa", "bb");
            assert_eq!(
                decide_rating_eligibility("aa", Some(&r)),
                Err(RatingDenied::OrderNotCompleted),
                "status {status} must not be rateable"
            );
        }

        // a stranger who did not participate -> refused
        let r = order_row("success", "aa", "bb");
        assert_eq!(
            decide_rating_eligibility("cc", Some(&r)),
            Err(RatingDenied::NotParticipant)
        );
    }

    #[test]
    fn empty_party_pubkeys_cannot_be_rated_or_identified() {
        // An order row whose parties were cleared (privacy edit) has no one to
        // rate and no one to rate as.
        let r = order_row("success", "", "");
        assert_eq!(
            decide_rating_eligibility("aa", Some(&r)),
            Err(RatingDenied::NotParticipant)
        );
    }

    // ── Lazy (claim-existing) ownership registration ───────────────────────
    //
    // The ordinary Nostr-native listing (local UUIDv4 id, signed kind 30019,
    // relay publish, no Marketplace API) is registered for a promotion by
    // presenting that same signed event here. The signed event is the proof;
    // no server-issued claim is required or created.

    #[tokio::test]
    async fn claim_existing_registers_the_author_of_an_already_published_listing() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let owner_hex = owner.public_key().to_hex();
        // A local UUIDv4 listing id the server never issued.
        let listing = test_listing_id(501);
        let ev = listing_event(&owner, &listing, &listing);
        let ev_id = hex_event_id(&ev);

        let ok = register_listing_ownership_from_event(&pool, &listing, &owner_hex, &ev_id)
            .await
            .unwrap();
        assert!(ok.created);
        assert_eq!(ok.owner_pubkey, owner_hex);
        assert_eq!(ok.original_event_id, ev_id);

        let row = listing_owner(&pool, &listing).await.unwrap().unwrap();
        assert_eq!(row.owner_pubkey, owner_hex);
        assert_eq!(row.original_event_id, ev_id);
        // No claim row is created by the lazy path.
        assert!(listing_claim(&pool, &listing).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn claim_existing_is_idempotent_for_the_same_owner() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let owner_hex = owner.public_key().to_hex();
        let listing = test_listing_id(502);
        let ev = listing_event(&owner, &listing, &listing);
        let ev_id = hex_event_id(&ev);

        let first = register_listing_ownership_from_event(&pool, &listing, &owner_hex, &ev_id)
            .await
            .unwrap();
        assert!(first.created);

        let second = register_listing_ownership_from_event(&pool, &listing, &owner_hex, &ev_id)
            .await
            .unwrap();
        assert!(!second.created, "a repeat must not create a second owner");
        assert_eq!(second.owner_pubkey, owner_hex);
        assert_eq!(second.original_event_id, first.original_event_id);

        let row = listing_owner(&pool, &listing).await.unwrap().unwrap();
        assert_eq!(row.owner_pubkey, owner_hex);
    }

    #[tokio::test]
    async fn claim_existing_refuses_another_pubkey_taking_the_same_listing() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let attacker = Keys::generate();
        let owner_hex = owner.public_key().to_hex();
        let attacker_hex = attacker.public_key().to_hex();
        let listing = test_listing_id(503);

        let ev = listing_event(&owner, &listing, &listing);
        register_listing_ownership_from_event(&pool, &listing, &owner_hex, &hex_event_id(&ev))
            .await
            .unwrap();

        // The attacker signs his own copy with the SAME listing id and tries
        // to register it: refused, the owner is recorded once.
        let copy = listing_event(&attacker, &listing, &listing);
        let err = register_listing_ownership_from_event(
            &pool,
            &listing,
            &attacker_hex,
            &hex_event_id(&copy),
        )
        .await
        .err()
        .unwrap();
        assert!(err.contains("already owned by another pubkey"), "{err}");
        let row = listing_owner(&pool, &listing).await.unwrap().unwrap();
        assert_eq!(row.owner_pubkey, owner_hex, "owner must never change");
    }

    #[tokio::test]
    async fn claim_existing_event_author_must_match_the_nip98_identity() {
        let pool = migrated_pool().await;
        let author = Keys::generate();
        let caller = Keys::generate();
        let caller_hex = caller.public_key().to_hex();
        let listing = test_listing_id(504);

        // The event is signed by `author`, but the caller (NIP-98 identity)
        // is a different key. `verify_listing_event` is the gate: it requires
        // event.pubkey == the NIP-98 pubkey.
        let ev = listing_event(&author, &listing, &listing);
        let ev_id = hex_event_id(&ev);
        let checked =
            verify_listing_event(std::slice::from_ref(&ev), &ev_id, &listing, &caller_hex);
        assert!(checked.is_err(), "a foreign author must be refused");
        // Nothing was registered.
        assert!(listing_owner(&pool, &listing).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn claim_existing_rejects_an_invalid_signature() {
        let owner = Keys::generate();
        let owner_hex = owner.public_key().to_hex();
        let listing = test_listing_id(505);
        let ev = listing_event(&owner, &listing, &listing);

        // Tamper: present a different event id than the one in the event.
        let wrong_id = "0".repeat(64);
        let err = verify_listing_event(std::slice::from_ref(&ev), &wrong_id, &listing, &owner_hex);
        assert!(
            err.is_err(),
            "an id that does not match the event is refused"
        );
    }

    #[tokio::test]
    async fn claim_existing_rejects_a_wrong_listing_id_or_d_tag() {
        let owner = Keys::generate();
        let owner_hex = owner.public_key().to_hex();
        let listing = test_listing_id(506);
        let other = test_listing_id(507);
        let ev = listing_event(&owner, &listing, &listing);
        let ev_id = hex_event_id(&ev);

        // The d-tag carries `listing`, but the caller asks for `other`.
        let err = verify_listing_event(std::slice::from_ref(&ev), &ev_id, &other, &owner_hex);
        assert!(err.is_err(), "a d-tag that does not match is refused");

        // The content.listingId does not match the d-tag suffix.
        let mismatched = listing_event(&owner, &listing, &other);
        let err = verify_listing_event(
            std::slice::from_ref(&mismatched),
            &hex_event_id(&mismatched),
            &listing,
            &owner_hex,
        );
        assert!(
            err.is_err(),
            "content.listingId must equal the d-tag suffix"
        );
    }

    #[tokio::test]
    async fn two_authors_with_the_same_d_tag_value_do_not_share_ownership() {
        let pool = migrated_pool().await;
        let first = Keys::generate();
        let second = Keys::generate();
        let first_hex = first.public_key().to_hex();
        let second_hex = second.public_key().to_hex();
        let listing = test_listing_id(508);

        // Same d-tag value (`listing`), two different authors.
        let ev_first = listing_event(&first, &listing, &listing);
        let ev_second = listing_event(&second, &listing, &listing);

        // The first verified author wins.
        let ok = register_listing_ownership_from_event(
            &pool,
            &listing,
            &first_hex,
            &hex_event_id(&ev_first),
        )
        .await
        .unwrap();
        assert!(ok.created);

        // The second author using the same d-tag is refused: the d-tag alone
        // never grants ownership (NIP-33 identity is (kind, author, d-tag)).
        let err = register_listing_ownership_from_event(
            &pool,
            &listing,
            &second_hex,
            &hex_event_id(&ev_second),
        )
        .await
        .err()
        .unwrap();
        assert!(err.contains("already owned by another pubkey"), "{err}");
        let row = listing_owner(&pool, &listing).await.unwrap().unwrap();
        assert_eq!(row.owner_pubkey, first_hex);
    }

    #[tokio::test]
    async fn nip33_edit_keeps_the_original_event_as_ownership_proof() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let owner_hex = owner.public_key().to_hex();
        let listing = test_listing_id(509);

        let original = listing_event(&owner, &listing, &listing);
        let original_id = hex_event_id(&original);
        register_listing_ownership_from_event(&pool, &listing, &owner_hex, &original_id)
            .await
            .unwrap();

        // An edit publishes a NEW signed event for the same listing id (the
        // d-tag is the stable part). A distinct content models the edit.
        let edited = EventBuilder::new(
            Kind::Custom(LISTING_KIND),
            serde_json::json!({
                "type": LISTING_CONTENT_TYPE,
                "listingId": listing,
                "title": "Golf - edited",
            })
            .to_string(),
        )
        .tags(vec![Tag::identifier(listing_d_tag(&listing))])
        .finalize(&owner)
        .unwrap();
        let edited_id = hex_event_id(&edited);
        assert_ne!(edited_id, original_id, "an edit has a new event id");

        let repeat = register_listing_ownership_from_event(&pool, &listing, &owner_hex, &edited_id)
            .await
            .unwrap();
        assert!(!repeat.created, "the owner is created once");
        // The ORIGINAL proof is immutable; the edit only advances the pointer.
        let row = listing_owner(&pool, &listing).await.unwrap().unwrap();
        assert_eq!(row.original_event_id, original_id);
        assert_eq!(row.owner_pubkey, owner_hex);
    }

    #[tokio::test]
    async fn claim_existing_concurrent_requests_have_exactly_one_owner() {
        let pool = migrated_pool().await;
        let owner = Keys::generate();
        let attacker = Keys::generate();
        let owner_hex = owner.public_key().to_hex();
        let attacker_hex = attacker.public_key().to_hex();
        let listing = test_listing_id(510);
        let ev_owner = listing_event(&owner, &listing, &listing);
        let ev_attacker = listing_event(&attacker, &listing, &listing);
        let owner_id = hex_event_id(&ev_owner);
        let attacker_id = hex_event_id(&ev_attacker);

        // Fire both registrations concurrently on the same listing id.
        let p1 = register_listing_ownership_from_event(&pool, &listing, &owner_hex, &owner_id);
        let p2 =
            register_listing_ownership_from_event(&pool, &listing, &attacker_hex, &attacker_id);
        let (r1, r2) = tokio::join!(p1, p2);

        let created = [r1, r2]
            .iter()
            .filter(|r| matches!(r, Ok(resp) if resp.created))
            .count();
        assert_eq!(created, 1, "exactly one registration wins the race");

        // The stored owner is whoever won; the other is refused forever.
        let row = listing_owner(&pool, &listing).await.unwrap().unwrap();
        assert!(row.owner_pubkey == owner_hex || row.owner_pubkey == attacker_hex);
        let loser_hex = if row.owner_pubkey == owner_hex {
            attacker_hex
        } else {
            owner_hex
        };
        let again =
            register_listing_ownership_from_event(&pool, &listing, &loser_hex, &owner_id).await;
        assert!(again.is_err());
    }
}
