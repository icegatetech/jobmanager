use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Longest key of a [`Baggage`] entry, in bytes.
pub const MAX_BAGGAGE_KEY_BYTES: usize = 128;

/// Longest value of a [`Baggage`] entry, in bytes.
pub const MAX_BAGGAGE_VALUE_BYTES: usize = 256;

/// Most bytes all the keys and values of one [`Baggage`] may hold together.
pub const MAX_BAGGAGE_BYTES: usize = 2048;

/// Why a [`Baggage`] refused an entry. The map is left as it was.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum BaggageError {
    /// The key is empty.
    #[error("a baggage key must not be empty")]
    EmptyKey,

    /// The key is longer than [`MAX_BAGGAGE_KEY_BYTES`].
    #[error("baggage key '{key}' is {bytes} bytes, past the limit of {MAX_BAGGAGE_KEY_BYTES}")]
    KeyTooLong {
        /// The refused key.
        key: String,
        /// Its length in bytes.
        bytes: usize,
    },

    /// The value is longer than [`MAX_BAGGAGE_VALUE_BYTES`].
    #[error("the value of baggage key '{key}' is {bytes} bytes, past the limit of {MAX_BAGGAGE_VALUE_BYTES}")]
    ValueTooLong {
        /// The key the refused value was for.
        key: String,
        /// The length of the value in bytes.
        bytes: usize,
    },

    /// The entry would take the map past [`MAX_BAGGAGE_BYTES`].
    #[error("baggage would be {bytes} bytes, past the limit of {MAX_BAGGAGE_BYTES}")]
    TooLarge {
        /// What the map would hold in bytes with the entry.
        bytes: usize,
    },
}

/// Open key-value pairs a task carries, which this crate stores and hands back but never reads.
///
/// What the keys mean is the consumer's business. The bounds keep the stored state from growing
/// with them: [`MAX_BAGGAGE_KEY_BYTES`] and [`MAX_BAGGAGE_VALUE_BYTES`] for one entry, and
/// [`MAX_BAGGAGE_BYTES`] for the keys and values of the whole map together.
///
/// Entries are held in key order, so the same entries always store the same bytes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Baggage(BTreeMap<String, String>);

impl Baggage {
    /// An empty baggage.
    pub const fn new() -> Self {
        Self(BTreeMap::new())
    }

    /// Sets `key` to `value`, replacing an earlier entry of `key`.
    ///
    /// # Errors
    ///
    /// A [`BaggageError`] naming the limit the entry passes; nothing is inserted then, and an
    /// earlier entry of `key` stays as it was.
    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<String>) -> Result<(), BaggageError> {
        let key = key.into();
        let value = value.into();
        if key.is_empty() {
            return Err(BaggageError::EmptyKey);
        }
        if key.len() > MAX_BAGGAGE_KEY_BYTES {
            return Err(BaggageError::KeyTooLong { bytes: key.len(), key });
        }
        if value.len() > MAX_BAGGAGE_VALUE_BYTES {
            return Err(BaggageError::ValueTooLong {
                bytes: value.len(),
                key,
            });
        }

        let replaced_bytes = self.0.get(&key).map_or(0, |earlier| key.len() + earlier.len());
        let bytes = self.byte_len() - replaced_bytes + key.len() + value.len();
        if bytes > MAX_BAGGAGE_BYTES {
            return Err(BaggageError::TooLarge { bytes });
        }

        self.0.insert(key, value);
        Ok(())
    }

    /// The value of `key`, if it has an entry.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }

    /// The entries in key order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(key, value)| (key.as_str(), value.as_str()))
    }

    /// Whether there are no entries.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Copies every entry of `over` into this map, replacing an entry of the same key.
    ///
    /// Both maps are within the limits, but their union may not be, so the bound on the total is
    /// not enforced here: the result is for a reader to look at, never one to store.
    pub(crate) fn overlay(&mut self, over: &Self) {
        self.0.extend(over.0.iter().map(|(key, value)| (key.clone(), value.clone())));
    }

    fn byte_len(&self) -> usize {
        self.0.iter().map(|(key, value)| key.len() + value.len()).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A string of `count` two-byte characters, so a limit in bytes is told from one in characters.
    fn two_byte_chars(count: usize) -> String {
        "\u{e9}".repeat(count)
    }

    #[test]
    fn baggage_refuses_an_empty_key() {
        assert_eq!(Baggage::new().insert("", "v"), Err(BaggageError::EmptyKey));
    }

    #[test]
    fn baggage_limits_count_bytes() {
        let mut baggage = Baggage::new();

        baggage.insert(two_byte_chars(64), "v").expect("128 bytes is at the limit");

        let key_error = baggage.insert(two_byte_chars(65), "v").unwrap_err();
        assert!(
            matches!(key_error, BaggageError::KeyTooLong { bytes: 130, .. }),
            "{key_error:?}"
        );
        let value_error = baggage.insert("k", two_byte_chars(129)).unwrap_err();
        assert!(
            matches!(value_error, BaggageError::ValueTooLong { bytes: 258, .. }),
            "{value_error:?}"
        );
    }

    #[test]
    fn baggage_refuses_an_entry_past_the_total() {
        let mut baggage = Baggage::new();
        let value = "v".repeat(MAX_BAGGAGE_VALUE_BYTES);
        let entry_bytes = MAX_BAGGAGE_KEY_BYTES + MAX_BAGGAGE_VALUE_BYTES;
        let accepted = MAX_BAGGAGE_BYTES / entry_bytes;
        for position in 0..accepted {
            baggage
                .insert(format!("{position:0>MAX_BAGGAGE_KEY_BYTES$}"), value.clone())
                .expect("the entry fits the total");
        }
        let before = baggage.clone();

        let error = baggage
            .insert(format!("{accepted:0>MAX_BAGGAGE_KEY_BYTES$}"), value)
            .unwrap_err();

        assert_eq!(
            error,
            BaggageError::TooLarge {
                bytes: (accepted + 1) * entry_bytes
            }
        );
        assert_eq!(baggage, before);
    }

    #[test]
    fn baggage_insert_replaces_a_key() {
        let mut baggage = Baggage::new();
        baggage.insert("k", "first").expect("fits");

        baggage.insert("k", "second").expect("fits");

        assert_eq!(baggage.get("k"), Some("second"));
        assert_eq!(baggage.iter().count(), 1);
        assert_eq!(baggage.byte_len(), "k".len() + "second".len());
    }

    #[test]
    fn baggage_replaces_a_value_at_the_total_limit() {
        let mut baggage = Baggage::new();
        let value = "v".repeat(MAX_BAGGAGE_VALUE_BYTES);
        for position in 0..5 {
            baggage
                .insert(format!("{position:0>MAX_BAGGAGE_KEY_BYTES$}"), value.clone())
                .expect("fits");
        }

        baggage
            .insert(format!("{:0>MAX_BAGGAGE_KEY_BYTES$}", 0), "short")
            .expect("a replacement that shrinks the entry always fits");
    }

    #[test]
    fn overlay_prefers_the_entries_laid_over() {
        let mut base = Baggage::new();
        base.insert("k", "base").expect("fits");
        base.insert("only", "d").expect("fits");
        let mut over = Baggage::new();
        over.insert("k", "over").expect("fits");

        base.overlay(&over);

        assert_eq!(base.get("k"), Some("over"));
        assert_eq!(base.get("only"), Some("d"));
    }
}
