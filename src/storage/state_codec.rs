//! Serialization of stored job state, shared by object-store backends.

use crate::storage::state::StoredJob;
use crate::storage::{StorageError, StorageResult};

pub(crate) trait JobStateCodec: Send + Sync {
    fn file_extension(&self) -> &'static str;
    fn content_type(&self) -> &'static str;
    fn serialize(&self, job: &StoredJob) -> StorageResult<Vec<u8>>;
    fn deserialize(&self, data: &[u8]) -> StorageResult<StoredJob>;
}

/// Serialization format used to persist job state as a storage object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobStateCodecKind {
    /// Human-readable JSON. Larger on the wire and slower to (de)serialize than `Cbor`, but
    /// lets an operator read or hand-edit a job's state object directly in a storage console.
    Json,
    /// Compact binary CBOR. Prefer this once state objects are only ever read by the crate
    /// itself, since the smaller payload reduces request latency and storage cost.
    Cbor,
}

impl JobStateCodecKind {
    /// Every kind, which is what a stored object's codec is told by its name from: a kind left out
    /// here is one whose objects no reader of the stored state finds.
    const ALL: [Self; 2] = [Self::Json, Self::Cbor];

    pub(crate) const fn codec(self) -> &'static dyn JobStateCodec {
        match self {
            Self::Json => &JsonJobStateCodec,
            Self::Cbor => &CborJobStateCodec,
        }
    }

    /// Kind whose extension `file_name` ends with, or `None` for a name no codec writes.
    pub(crate) fn find_by_file_name(file_name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|kind| file_name.ends_with(kind.codec().file_extension()))
    }
}

struct JsonJobStateCodec;

impl JobStateCodec for JsonJobStateCodec {
    fn file_extension(&self) -> &'static str {
        ".json"
    }

    fn content_type(&self) -> &'static str {
        "application/json"
    }

    fn serialize(&self, job: &StoredJob) -> StorageResult<Vec<u8>> {
        serde_json::to_vec_pretty(job).map_err(|e| StorageError::Serialization(e.to_string()))
    }

    fn deserialize(&self, data: &[u8]) -> StorageResult<StoredJob> {
        serde_json::from_slice(data).map_err(|e| StorageError::Serialization(e.to_string()))
    }
}

struct CborJobStateCodec;

impl JobStateCodec for CborJobStateCodec {
    fn file_extension(&self) -> &'static str {
        ".cbor"
    }

    fn content_type(&self) -> &'static str {
        "application/cbor"
    }

    fn serialize(&self, job: &StoredJob) -> StorageResult<Vec<u8>> {
        let mut buffer = Vec::new();
        ciborium::ser::into_writer(job, &mut buffer).map_err(|e| StorageError::Serialization(e.to_string()))?;
        Ok(buffer)
    }

    fn deserialize(&self, data: &[u8]) -> StorageResult<StoredJob> {
        ciborium::de::from_reader(data).map_err(|e| StorageError::Serialization(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Extensions locate existing objects; changing one makes previously saved state invisible.
    #[test]
    fn each_codec_names_its_file_extension_and_content_type() {
        let json_codec = JobStateCodecKind::Json.codec();
        let cbor_codec = JobStateCodecKind::Cbor.codec();

        assert_eq!(json_codec.file_extension(), ".json");
        assert_eq!(json_codec.content_type(), "application/json");
        assert_eq!(cbor_codec.file_extension(), ".cbor");
        assert_eq!(cbor_codec.content_type(), "application/cbor");
    }

    /// The extension is what a reader of the stored state tells the codec of an object by, so
    /// every kind has to be found from a name it writes - and a name only its own extension ends.
    #[test]
    fn each_kind_is_found_by_the_extension_it_writes() {
        assert_eq!(
            JobStateCodecKind::find_by_file_name("state-18446744073709551614.json"),
            Some(JobStateCodecKind::Json)
        );
        assert_eq!(
            JobStateCodecKind::find_by_file_name("state-18446744073709551614.cbor"),
            Some(JobStateCodecKind::Cbor)
        );
        assert_eq!(
            JobStateCodecKind::find_by_file_name("state-18446744073709551614.txt"),
            None
        );
        assert_eq!(
            JobStateCodecKind::find_by_file_name("state-18446744073709551614json"),
            None
        );
    }
}
