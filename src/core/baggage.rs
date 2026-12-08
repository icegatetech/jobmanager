use std::collections::BTreeMap;

use serde::{Deserialize, Serialize, Serializer};
use thiserror::Error;

/// Longest key of a [`Baggage`] entry, in bytes.
pub const MAX_BAGGAGE_KEY_BYTES: usize = 128;

/// Longest value of a [`Baggage`] entry, in bytes.
pub const MAX_BAGGAGE_VALUE_BYTES: usize = 256;

/// Most bytes all the keys and values of one [`Baggage`] may hold together.
pub const MAX_BAGGAGE_BYTES: usize = 2048;

/// Why a [`Baggage`] refused an entry, or a map of entries it was built from.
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

    /// The entries would take the map past [`MAX_BAGGAGE_BYTES`].
    #[error("baggage would be {bytes} bytes, past the limit of {MAX_BAGGAGE_BYTES}")]
    TooLarge {
        /// What the map would hold, in bytes.
        bytes: usize,
    },
}

/// Open key-value pairs a task carries, which this crate keeps with the task and hands back but
/// never reads.
///
/// What the keys mean is the consumer's business; how much they hold is not.
/// [`MAX_BAGGAGE_KEY_BYTES`] and [`MAX_BAGGAGE_VALUE_BYTES`] bound one entry and
/// [`MAX_BAGGAGE_BYTES`] the keys and values of the whole map together, so a task stays small
/// whatever a consumer gives it. A baggage built through this API is held to them, entry by entry
/// with [`Self::insert`] or whole from a map with [`TryFrom`], which deserialization goes through.
///
/// Entries are held in key order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(try_from = "BTreeMap<String, String>")]
pub struct Baggage(BTreeMap<String, String>);

// By hand because the derive's `transparent` cannot be combined with the `try_from` above; a
// baggage is written as its map, which is what the conversion reads back.
impl Serialize for Baggage {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

/// Holds every entry of `entries` to the limits [`Baggage::insert`] holds an entry to, and the map
/// to the total. Of several entries past a limit of their own, the first in key order is reported.
impl TryFrom<BTreeMap<String, String>> for Baggage {
    type Error = BaggageError;

    fn try_from(entries: BTreeMap<String, String>) -> Result<Self, Self::Error> {
        let mut bytes = 0;
        for (key, value) in &entries {
            Self::check_entry(key, value)?;
            bytes += key.len() + value.len();
        }
        if bytes > MAX_BAGGAGE_BYTES {
            return Err(BaggageError::TooLarge { bytes });
        }
        Ok(Self(entries))
    }
}

impl Baggage {
    /// An empty baggage.
    pub const fn new() -> Self {
        Self(BTreeMap::new())
    }

    /// A baggage of `entries` as they are, held to none of the limits.
    ///
    /// For the entries a task already holds: the limits bound what is added to a baggage, and a
    /// task keeps what it holds whatever limits the entries were added under.
    pub(crate) const fn from_entries_unchecked(entries: BTreeMap<String, String>) -> Self {
        Self(entries)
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
        Self::check_entry(&key, &value)?;

        let replaced_bytes = self.0.get(&key).map_or(0, |earlier| key.len() + earlier.len());
        let bytes = self.byte_len() - replaced_bytes + key.len() + value.len();
        if bytes > MAX_BAGGAGE_BYTES {
            return Err(BaggageError::TooLarge { bytes });
        }

        self.0.insert(key, value);
        Ok(())
    }

    /// Sets every entry of `other`, each replacing an earlier entry of its key.
    ///
    /// All or nothing: the entries of `other` already passed the limits of one entry, so only the
    /// total can refuse them, and then none is set.
    ///
    /// # Errors
    ///
    /// [`BaggageError::TooLarge`] if the entries would take the map past [`MAX_BAGGAGE_BYTES`];
    /// this baggage is then left as it was.
    pub fn extend(&mut self, other: Self) -> Result<(), BaggageError> {
        let (replaced_bytes, added_bytes) =
            other.0.iter().fold((0, 0), |(replaced_bytes, added_bytes), (key, value)| {
                let earlier_bytes = self.0.get(key).map_or(0, |earlier| key.len() + earlier.len());
                (replaced_bytes + earlier_bytes, added_bytes + key.len() + value.len())
            });
        let bytes = self.byte_len() - replaced_bytes + added_bytes;
        if bytes > MAX_BAGGAGE_BYTES {
            return Err(BaggageError::TooLarge { bytes });
        }

        self.0.extend(other.0);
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

    /// The entries as the map that holds them.
    pub(crate) const fn entries(&self) -> &BTreeMap<String, String> {
        &self.0
    }

    /// Refuses an entry past a limit of one entry; the total is the caller's to check.
    fn check_entry(key: &str, value: &str) -> Result<(), BaggageError> {
        if key.is_empty() {
            return Err(BaggageError::EmptyKey);
        }
        if key.len() > MAX_BAGGAGE_KEY_BYTES {
            return Err(BaggageError::KeyTooLong {
                key: key.to_owned(),
                bytes: key.len(),
            });
        }
        if value.len() > MAX_BAGGAGE_VALUE_BYTES {
            return Err(BaggageError::ValueTooLong {
                key: key.to_owned(),
                bytes: value.len(),
            });
        }
        Ok(())
    }

    fn byte_len(&self) -> usize {
        self.0.iter().map(|(key, value)| key.len() + value.len()).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A string of `count` two-byte characters, so a limit in bytes is told from one in characters.
    fn build_two_byte_chars(count: usize) -> String {
        "\u{e9}".repeat(count)
    }

    #[test]
    fn baggage_refuses_an_empty_key() {
        assert_eq!(Baggage::new().insert("", "v"), Err(BaggageError::EmptyKey));
    }

    #[test]
    fn baggage_limits_count_bytes() {
        let mut baggage = Baggage::new();

        baggage
            .insert(build_two_byte_chars(64), "v")
            .expect("128 bytes is at the limit");

        let key_error = baggage.insert(build_two_byte_chars(65), "v").unwrap_err();
        assert!(
            matches!(key_error, BaggageError::KeyTooLong { bytes: 130, .. }),
            "{key_error:?}"
        );
        let value_error = baggage.insert("k", build_two_byte_chars(129)).unwrap_err();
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

    /// Five entries of a longest key and a longest value: 1920 bytes, 128 short of the total.
    fn build_five_longest_entries() -> Baggage {
        let mut baggage = Baggage::new();
        for position in 0..5 {
            baggage
                .insert(format!("{position:0>128}"), "v".repeat(256))
                .expect("the entry fits the total");
        }
        baggage
    }

    #[test]
    fn baggage_accepts_the_total_limit_and_refuses_one_byte_past_it() {
        let mut baggage = build_five_longest_entries();

        assert_eq!(baggage.insert("r", "v".repeat(127)), Ok(()));
        assert_eq!(baggage.byte_len(), 2048);
        let before = baggage.clone();
        assert_eq!(baggage.insert("z", ""), Err(BaggageError::TooLarge { bytes: 2049 }));
        assert_eq!(baggage, before);
    }

    /// A replacement is measured without the entry it replaces, so a map at the total can still
    /// change a value for one as long.
    #[test]
    fn baggage_replaces_a_value_at_the_total_limit() {
        let mut baggage = build_five_longest_entries();
        baggage.insert("r", "v".repeat(127)).expect("2048 bytes is at the total");
        let key = format!("{:0>128}", 0);

        baggage
            .insert(key.as_str(), "w".repeat(256))
            .expect("a value as long as the one it replaces fits");

        assert_eq!(baggage.get(&key), Some("w".repeat(256).as_str()));
        assert_eq!(baggage.byte_len(), 2048);
    }

    /// A map built from outside the crate passes the checks an entry inserted one at a time does,
    /// each refused with the limit it passes.
    #[test]
    fn deserialized_baggage_refuses_what_insert_refuses() {
        let over_total = (0..6)
            .map(|position| format!(r#""{position:0>128}": "{}""#, "v".repeat(256)))
            .collect::<Vec<_>>()
            .join(", ");
        let cases = [
            (r#"{"": "v"}"#.to_string(), BaggageError::EmptyKey),
            (
                format!(r#"{{"{}": "v"}}"#, "k".repeat(129)),
                BaggageError::KeyTooLong {
                    key: "k".repeat(129),
                    bytes: 129,
                },
            ),
            (
                format!(r#"{{"k": "{}"}}"#, "v".repeat(257)),
                BaggageError::ValueTooLong {
                    key: "k".to_string(),
                    bytes: 257,
                },
            ),
            (format!("{{{over_total}}}"), BaggageError::TooLarge { bytes: 2304 }),
        ];

        for (json, expected_error) in cases {
            let error = serde_json::from_str::<Baggage>(&json).expect_err("the map passes a limit");

            assert!(
                error.to_string().starts_with(&expected_error.to_string()),
                "expected {expected_error:?}, got: {error}"
            );
        }
    }

    /// What a baggage serializes to deserializes back to the same entries, at the total as well:
    /// the conversion accepts what `insert` accepts.
    #[test]
    fn baggage_round_trips_through_json_at_the_total_limit() {
        let mut baggage = build_five_longest_entries();
        baggage
            .insert("\u{fc}", build_two_byte_chars(63))
            .expect("2048 bytes is at the total");
        assert_eq!(baggage.byte_len(), 2048);

        let json = serde_json::to_string(&baggage).expect("a baggage serializes");

        assert_eq!(
            serde_json::from_str::<Baggage>(&json).expect("within the limits"),
            baggage
        );
    }

    #[test]
    fn baggage_extend_replaces_its_keys_and_keeps_the_rest() {
        let mut baggage = Baggage::new();
        baggage.insert("k", "first").expect("fits");
        baggage.insert("only", "kept").expect("fits");
        let mut other = Baggage::new();
        other.insert("k", "second").expect("fits");
        other.insert("new", "added").expect("fits");

        baggage.extend(other).expect("fits");

        assert_eq!(
            baggage.entries(),
            &BTreeMap::from([
                ("k".to_string(), "second".to_string()),
                ("new".to_string(), "added".to_string()),
                ("only".to_string(), "kept".to_string()),
            ])
        );
    }

    /// One entry of `other` past the total refuses them all, the ones that would have fitted too.
    #[test]
    fn baggage_extend_past_the_total_sets_none_of_the_entries() {
        let mut baggage = build_five_longest_entries();
        let before = baggage.clone();
        let mut other = Baggage::new();
        other.insert("a", "v".repeat(10)).expect("fits");
        other.insert("b", "v".repeat(200)).expect("fits");

        let error = baggage.extend(other).unwrap_err();

        assert_eq!(error, BaggageError::TooLarge { bytes: 1920 + 11 + 201 });
        assert_eq!(baggage, before);
    }

    /// The total holds for `extend` to the byte: one byte past it refuses the entry.
    ///
    /// Checked by breaking it: letting `extend` accept one byte past the total.
    #[test]
    fn baggage_extend_refuses_one_byte_past_the_total() {
        let mut baggage = build_five_longest_entries();
        baggage.insert("r", "v".repeat(127)).expect("2048 bytes is at the total");
        let before = baggage.clone();
        let mut other = Baggage::new();
        other.insert("z", "").expect("fits");

        assert_eq!(baggage.extend(other), Err(BaggageError::TooLarge { bytes: 2049 }));
        assert_eq!(baggage, before);
    }

    /// A map built from outside the crate is held to the total to the byte, as `insert` is.
    ///
    /// Checked by breaking it: letting the conversion accept one byte past the total.
    #[test]
    fn baggage_from_a_map_one_byte_past_the_total_is_refused() {
        let mut entries: BTreeMap<String, String> =
            (0..5).map(|position| (format!("{position:0>128}"), "v".repeat(256))).collect();
        entries.insert("r".to_string(), "v".repeat(128));

        assert_eq!(Baggage::try_from(entries), Err(BaggageError::TooLarge { bytes: 2049 }));
    }

    /// As with `insert`, an entry `other` replaces is measured without its earlier value.
    #[test]
    fn baggage_extend_replaces_a_value_at_the_total_limit() {
        let mut baggage = build_five_longest_entries();
        baggage.insert("r", "v".repeat(127)).expect("2048 bytes is at the total");
        let mut other = Baggage::new();
        other.insert("r", "w".repeat(127)).expect("fits");

        baggage.extend(other).expect("a value as long as the one it replaces fits");

        assert_eq!(baggage.get("r"), Some("w".repeat(127).as_str()));
        assert_eq!(baggage.byte_len(), 2048);
    }
}
