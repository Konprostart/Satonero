//! Encryption for per-user Telegram bot tokens.
//!
//! Tokens are sealed with NIP-44 (the same vetted construction the node
//! already uses for every encrypted relay payload), keyed by the node's own
//! Nostr key pair against itself. The plaintext token therefore never exists
//! in the database, and the key never leaves the node — there is no extra
//! secret to provision and no new dependency to pull in.

use mostro_core::error::MostroError::{self, *};
use mostro_core::error::ServiceError;
use nostr_sdk::prelude::{nip44, Keys};

/// Seals `token` into a NIP-44 payload addressed to the node itself.
pub fn encrypt(keys: &Keys, token: &str) -> Result<String, MostroError> {
    let me = keys.public_key();
    nip44::encrypt(
        keys.secret_key(),
        &me,
        token.as_bytes(),
        nip44::Version::default(),
    )
    .map_err(|_| MostroInternalErr(ServiceError::IOError("telegram seal failed".into())))
}

/// Reverses [`encrypt`].
pub fn decrypt(keys: &Keys, payload: &str) -> Result<String, MostroError> {
    let me = keys.public_key();
    let plain = nip44::decrypt(keys.secret_key(), &me, payload).map_err(|_| {
        MostroInternalErr(ServiceError::IOError(
            "telegram token cannot be opened (node key changed?)".into(),
        ))
    })?;
    String::from_utf8(plain)
        .map_err(|_| MostroInternalErr(ServiceError::IOError("telegram token not utf8".into())))
}

/// A bot token looks like `<digits>:<30+ url-safe chars>`. Rejecting
/// obviously malformed input early keeps junk out of the poll loop.
pub fn looks_like_token(token: &str) -> bool {
    let trimmed = token.trim();
    let Some((id, secret)) = trimmed.split_once(':') else {
        return false;
    };
    !id.is_empty()
        && id.len() <= 12
        && id.chars().all(|c| c.is_ascii_digit())
        && secret.len() >= 30
        && secret
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

/// Redacts a token for logs: only the numeric bot id is kept.
pub fn redact(token: &str) -> String {
    match token.split_once(':') {
        Some((id, _)) => format!("{id}:***"),
        None => "***".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys() -> Keys {
        Keys::generate()
    }

    #[test]
    fn roundtrips_a_token() {
        let k = keys();
        let token = "123456789:AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsaw";
        let sealed = encrypt(&k, token).unwrap();
        assert_ne!(sealed, token, "must not store the plaintext token");
        assert_eq!(decrypt(&k, &sealed).unwrap(), token);
    }

    #[test]
    fn another_key_cannot_open_it() {
        let sealed = encrypt(&keys(), "123456789:AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsaw").unwrap();
        assert!(decrypt(&keys(), &sealed).is_err());
    }

    #[test]
    fn token_shape_is_checked() {
        assert!(looks_like_token(
            "123456789:AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsaw"
        ));
        assert!(!looks_like_token("not-a-token"));
        assert!(!looks_like_token("123:short"));
        assert!(!looks_like_token(""));
        assert!(!looks_like_token("abc:AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsaw"));
    }

    #[test]
    fn redaction_hides_the_secret() {
        let r = redact("123456789:AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsaw");
        assert_eq!(r, "123456789:***");
        assert!(!r.contains("AAHdq"));
    }
}
