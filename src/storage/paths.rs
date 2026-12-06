//! Object keys shared by backends. Inverted iteration numbers put the newest state first
//! in an ascending listing; changing this layout requires migrating existing objects.

use crate::core::job::JobCode;
use crate::storage::state_codec::{JobStateCodec, JobStateCodecKind};
use crate::storage::{StorageError, StorageResult};

const JOB_STATE_FILE_PREFIX: &str = "state-";

/// Prefix a store's job state objects live under unless a backend's configuration overrides it.
/// Shared so that two backends pointed at one store find each other's objects.
pub(crate) const DEFAULT_STATE_PREFIX: &str = "jobs";

/// Keys of the state objects under one prefix, whatever codec wrote them.
///
/// The one description of the key layout: [`CodecStateObjectKeys`] builds and parses the keys of its own codec
/// through it, and a reader of the stored state, which meets objects of either codec under one
/// prefix, uses it directly.
///
/// A job code is one segment of a key, used verbatim:
/// [`JobRegistry::new`](crate::core::registry::JobRegistry::new) refuses a code holding a `/`, which
/// would put the state of one job below the prefix of another.
#[derive(Debug)]
pub(crate) struct StateObjectKeys {
    path_prefix: String,
}

impl StateObjectKeys {
    pub(crate) const fn new(path_prefix: String) -> Self {
        Self { path_prefix }
    }

    /// Prefix every state object under this prefix shares, which is what a `LIST` of every job
    /// asks for.
    pub(crate) fn build_state_prefix(&self) -> String {
        format!("{}/", self.path_prefix)
    }

    /// Prefix every state object of `job_code` shares, which is what a `LIST` of the job asks for.
    pub(crate) fn build_job_prefix(&self, job_code: &JobCode) -> String {
        format!("{}/{}/", self.path_prefix, job_code.as_str())
    }

    /// Key iteration `iter_num` of `job_code` is stored under by the codec `codec_kind` names.
    pub(crate) fn build_iteration_key(
        &self,
        job_code: &JobCode,
        iter_num: u64,
        codec_kind: JobStateCodecKind,
    ) -> String {
        self.build_key(job_code, iter_num, codec_kind.codec().file_extension())
    }

    fn build_key(&self, job_code: &JobCode, iter_num: u64, file_extension: &str) -> String {
        let inv_iter_num = u64::MAX - iter_num;
        format!(
            "{}{}{:020}{}",
            self.build_job_prefix(job_code),
            JOB_STATE_FILE_PREFIX,
            inv_iter_num,
            file_extension
        )
    }

    /// What `key` names, or `None` when it is not a state object under this prefix.
    ///
    /// A job code is one segment of its key -
    /// [`JobRegistry::new`](crate::core::registry::JobRegistry::new) holds every code to that - so a
    /// key nested deeper below a job's prefix is not a state object of that job or of any other:
    /// what follows the code is then no state object's name.
    pub(crate) fn parse_key<'a>(&self, key: &'a str) -> Option<StateObjectKey<'a>> {
        let relative_key = key.strip_prefix(self.path_prefix.as_str())?.strip_prefix('/')?;
        let (job_code, file_name) = relative_key.split_once('/')?;
        if job_code.is_empty() {
            return None;
        }
        let codec_kind = JobStateCodecKind::find_by_file_name(file_name)?;
        let iter_num = Self::parse_file_name(file_name, codec_kind.codec().file_extension())?;

        Some(StateObjectKey {
            job_code,
            iter_num,
            codec_kind,
        })
    }

    /// Iteration number `file_name` carries, or `None` when it is not the name of a state object
    /// written with `file_extension`.
    fn parse_file_name(file_name: &str, file_extension: &str) -> Option<u64> {
        let inv_iter_num = file_name
            .strip_prefix(JOB_STATE_FILE_PREFIX)?
            .strip_suffix(file_extension)?
            .parse::<u64>()
            .ok()?;

        Some(u64::MAX - inv_iter_num)
    }
}

/// What the key of a state object names.
pub(crate) struct StateObjectKey<'a> {
    job_code: &'a str,
    iter_num: u64,
    codec_kind: JobStateCodecKind,
}

impl<'a> StateObjectKey<'a> {
    pub(crate) const fn job_code(&self) -> &'a str {
        self.job_code
    }

    pub(crate) const fn iter_num(&self) -> u64 {
        self.iter_num
    }

    pub(crate) const fn codec_kind(&self) -> JobStateCodecKind {
        self.codec_kind
    }
}

/// Object keys of one backend: the prefix its state objects live under and the extension of the
/// codec that writes them.
///
/// Both are held together because a key is only readable back by the codec that produced it: a key
/// built with one extension and parsed with another names an iteration that is invisible to
/// cleanup.
pub(crate) struct CodecStateObjectKeys {
    state_object_keys: StateObjectKeys,
    file_extension: &'static str,
}

impl CodecStateObjectKeys {
    pub(crate) fn new(path_prefix: String, codec: &dyn JobStateCodec) -> Self {
        Self {
            state_object_keys: StateObjectKeys::new(path_prefix),
            file_extension: codec.file_extension(),
        }
    }

    /// Prefix every state object of `job_code` shares, which is what a `LIST` of the job asks for.
    pub(crate) fn build_job_prefix(&self, job_code: &JobCode) -> String {
        self.state_object_keys.build_job_prefix(job_code)
    }

    pub(crate) fn build_iteration_key(&self, job_code: &JobCode, iter_num: u64) -> String {
        self.state_object_keys.build_key(job_code, iter_num, self.file_extension)
    }

    /// Iteration number `key` carries, or [`StorageError::Other`] when the key is not a state
    /// object of this codec.
    pub(crate) fn parse_iteration_key(&self, key: &str) -> StorageResult<u64> {
        let (_, file_name) = key
            .rsplit_once('/')
            .ok_or_else(|| StorageError::Other(format!("Cannot split key {key}")))?;

        StateObjectKeys::parse_file_name(file_name, self.file_extension)
            .ok_or_else(|| StorageError::Other(format!("Invalid filename format {file_name}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_job_code() -> JobCode {
        JobCode::new("job")
    }

    fn build_json_keys() -> CodecStateObjectKeys {
        CodecStateObjectKeys::new("jobs".to_string(), JobStateCodecKind::Json.codec())
    }

    #[test]
    fn a_state_key_carries_the_inverted_iteration_number() {
        assert_eq!(
            build_json_keys().build_iteration_key(&build_job_code(), 1),
            "jobs/job/state-18446744073709551614.json"
        );
    }

    #[test]
    fn a_later_iteration_sorts_before_an_earlier_one() {
        let keys = build_json_keys();
        let earlier_key = keys.build_iteration_key(&build_job_code(), 1);
        let later_key = keys.build_iteration_key(&build_job_code(), 2);

        assert!(later_key < earlier_key, "{later_key} must sort before {earlier_key}");
    }

    #[test]
    fn every_boundary_iteration_survives_the_round_trip() {
        let keys = build_json_keys();

        for iter_num in [0_u64, 1, u64::MAX] {
            let key = keys.build_iteration_key(&build_job_code(), iter_num);

            let parsed_iter_num = keys.parse_iteration_key(&key).expect("a key this module built must parse");

            assert_eq!(parsed_iter_num, iter_num, "key was {key}");
        }
    }

    #[test]
    fn a_key_of_another_codec_is_refused() {
        let error = build_json_keys()
            .parse_iteration_key("jobs/job/state-18446744073709551614.cbor")
            .expect_err("a key of another codec must not parse");

        assert!(matches!(error, StorageError::Other(_)), "got: {error}");
    }

    #[test]
    fn a_key_without_a_directory_is_refused() {
        let error = build_json_keys()
            .parse_iteration_key("state-18446744073709551614.json")
            .expect_err("a key carrying no job directory must not parse");

        assert!(matches!(error, StorageError::Other(_)), "got: {error}");
    }

    #[test]
    fn a_key_whose_number_is_not_a_number_is_refused() {
        let error = build_json_keys()
            .parse_iteration_key("jobs/job/state-latest.json")
            .expect_err("a key whose number is not a number must not parse");

        assert!(matches!(error, StorageError::Other(_)), "got: {error}");
    }

    fn build_state_object_keys() -> StateObjectKeys {
        StateObjectKeys::new("jobs".to_string())
    }

    /// What a parsed key names, in a shape a case can compare.
    fn parse_state_key(key: &str) -> Option<(&str, u64, JobStateCodecKind)> {
        build_state_object_keys().parse_key(key).map(|state_object_key| {
            (
                state_object_key.job_code(),
                state_object_key.iter_num(),
                state_object_key.codec_kind(),
            )
        })
    }

    #[test]
    fn a_state_key_of_either_codec_names_its_job_iteration_and_codec() {
        assert_eq!(
            parse_state_key("jobs/job/state-18446744073709551614.json"),
            Some(("job", 1, JobStateCodecKind::Json))
        );
        assert_eq!(
            parse_state_key("jobs/job/state-18446744073709551612.cbor"),
            Some(("job", 3, JobStateCodecKind::Cbor))
        );
    }

    #[test]
    fn an_iteration_key_of_either_codec_is_built_by_the_layout_of_the_backends() {
        let keys = build_state_object_keys();

        assert_eq!(
            keys.build_iteration_key(&build_job_code(), 1, JobStateCodecKind::Json),
            "jobs/job/state-18446744073709551614.json"
        );
        assert_eq!(
            keys.build_iteration_key(&build_job_code(), 3, JobStateCodecKind::Cbor),
            "jobs/job/state-18446744073709551612.cbor"
        );
        assert_eq!(keys.build_state_prefix(), "jobs/");
    }

    /// Every key that is not a state object of a job directly under the prefix is refused rather
    /// than misread: a stray file, a key nested below a job's prefix, a name of no codec, a number
    /// that does not parse, a key outside the prefix or of a prefix that only begins like it, and
    /// one carrying no job at all.
    #[test]
    fn a_key_that_is_not_a_state_object_under_the_prefix_names_nothing() {
        for key in [
            "jobs/x.txt",
            "jobs/job/x.txt",
            "jobs/job/other/state-18446744073709551614.json",
            "jobs/job/state-18446744073709551614.txt",
            "jobs/job/state-latest.json",
            "other/job/state-18446744073709551614.json",
            "jobs2/job/state-18446744073709551614.json",
            "jobs//state-18446744073709551614.json",
            "jobs/state-18446744073709551614.json",
        ] {
            assert!(parse_state_key(key).is_none(), "{key} must name nothing");
        }
    }
}
