//! Pairing challenge for Telegram `/start`.
//!
//! The node long-polls the user's bot with the user's token, so it receives
//! every `/start` that bot gets. Without a challenge, the first one wins and
//! anyone who knows the bot's handle takes over the user's notifications.
//!
//! A `connect` mints 32 random bytes, returns them once to the app (inside the
//! `t.me/<bot>?start=<nonce>` link) and stores only SHA-256 of them. A
//! `/start` can bind a chat only when its payload hashes to a stored row that
//! is unexpired and belongs to the same `master_pubkey`, `bot_id` and
//! `generation`. The row is cleared in the same statement that writes
//! `chat_id`, so a nonce is consumed at most once and two racing `/start`s
//! cannot both win.

use bitcoin::hashes::{sha256, Hash};
use mostro_core::error::MostroError;
use rand::{thread_rng, RngCore};

/// How long a minted challenge stays valid.
pub const PAIRING_TTL_SECS: i64 = 600;

/// Length of the raw nonce handed to the user.
pub const NONCE_BYTES: usize = 32;

/// Alphabet chosen so the nonce is safe inside a Telegram deep link: Telegram
/// accepts `A-Za-z0-9_-` in a `?start=` payload and nothing else.
const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// Mints a fresh nonce and the hash to store for it.
///
/// The plaintext leaves this function exactly once — to the app — and is never
/// persisted or logged; only [`Challenge::hash`] is written to the database.
#[derive(Debug, Clone)]
pub struct Challenge {
    /// The value that goes into `t.me/<bot>?start=<nonce>`.
    pub nonce: String,
    /// Lowercase hex SHA-256 of [`Challenge::nonce`]; what the node stores.
    pub hash: String,
}

/// Base64url (no padding) over 32 random bytes.
fn encode_nonce(bytes: &[u8]) -> String {
    let mut out = String::with_capacity((bytes.len() * 8).div_ceil(6));
    let mut acc: u32 = 0;
    let mut bits: u32 = 0;
    for &b in bytes {
        acc = (acc << 8) | u32::from(b);
        bits += 8;
        while bits >= 6 {
            bits -= 6;
            out.push(ALPHABET[((acc >> bits) & 0x3f) as usize] as char);
        }
    }
    if bits > 0 {
        out.push(ALPHABET[((acc << (6 - bits)) & 0x3f) as usize] as char);
    }
    out
}

/// Lowercase hex SHA-256 of `nonce`.
pub fn hash_nonce(nonce: &str) -> String {
    sha256::Hash::hash(nonce.as_bytes()).to_string()
}

/// Mints a new challenge from the OS RNG.
pub fn mint() -> Challenge {
    let mut bytes = [0u8; NONCE_BYTES];
    thread_rng().fill_bytes(&mut bytes);
    let nonce = encode_nonce(&bytes);
    let hash = hash_nonce(&nonce);
    Challenge { nonce, hash }
}

/// Absolute expiry stamp for a challenge minted `now`.
pub fn expires_at(now: i64) -> i64 {
    now + PAIRING_TTL_SECS
}

/// Whether a `/start` payload could be a nonce we minted.
///
/// Cheap shape check before touching the database: the encoding above is
/// exactly 43 characters for 32 bytes, and Telegram payloads are also capped
/// at 64 bytes.
pub fn looks_like_nonce(payload: &str) -> bool {
    let len = payload.len();
    (16..=64).contains(&len)
        && payload
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nonce_is_url_safe_and_long_enough() {
        let c = mint();
        assert_eq!(c.nonce.len(), 43, "32 bytes base64url = 43 chars");
        assert!(looks_like_nonce(&c.nonce));
    }

    #[test]
    fn every_mint_is_unique() {
        let mut seen = std::collections::HashSet::new();
        for _ in 0..200 {
            assert!(seen.insert(mint().nonce), "a nonce repeated");
        }
    }

    #[test]
    fn hash_is_stable_and_hex() {
        let h = hash_nonce("abc");
        assert_eq!(h.len(), 64);
        assert_eq!(h, hash_nonce("abc"));
        assert_ne!(h, hash_nonce("abd"));
        assert!(h.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn the_stored_hash_is_not_the_nonce() {
        let c = mint();
        assert_ne!(c.hash, c.nonce, "storage must never hold the plaintext");
        assert_eq!(c.hash, hash_nonce(&c.nonce));
    }

    #[test]
    fn rejects_shapes_we_never_mint() {
        assert!(!looks_like_nonce(""));
        assert!(!looks_like_nonce("short"));
        assert!(!looks_like_nonce("has space in it"));
        assert!(!looks_like_nonce("slash/and+plus"));
        assert!(!looks_like_nonce(&"a".repeat(65)));
    }

    #[test]
    fn expiry_is_ten_minutes() {
        assert_eq!(expires_at(1_000), 1_600);
    }
}
