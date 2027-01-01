// SPDX-License-Identifier: Apache-2.0
//! Where `xtask itf-cache fetch` looks next for the traces that are missing (#4084).

#[cfg(test)]
#[path = "fetch_source_test.rs"]
mod tests;

/// What is known before the next request. A source that has been asked is no longer available.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SourceFacts {
  /// Every wanted trace lies in the cache with the hash of its manifest.
  pub already_local:    bool,
  /// The run must not use the network.
  pub offline:          bool,
  /// The S3 bucket is configured, has credentials, and its health probe answers.
  pub s3_available:     bool,
  /// The HTTPS mirror is configured.
  pub mirror_available: bool,
}

/// The next step of the fetch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceVerdict {
  /// Nothing is missing.
  NoOp,
  /// Ask the bucket.
  FetchS3,
  /// Ask the mirror.
  FetchMirror,
  /// Traces are missing, and no source is left.
  FailMissing,
}

/// Chooses the next source: none when nothing is missing, then the bucket, then the mirror.
pub fn source_verdict(facts: SourceFacts) -> SourceVerdict {
  if facts.already_local {
    SourceVerdict::NoOp
  } else if facts.offline {
    SourceVerdict::FailMissing
  } else if facts.s3_available {
    SourceVerdict::FetchS3
  } else if facts.mirror_available {
    SourceVerdict::FetchMirror
  } else {
    SourceVerdict::FailMissing
  }
}

/// The facts after the source that `asked` names has answered. That source is used up. `complete`
/// says whether every wanted trace is local now.
pub fn advance(facts: SourceFacts, asked: SourceVerdict, complete: bool) -> SourceFacts {
  let (s3_available, mirror_available) = match asked {
    | SourceVerdict::FetchS3 => (false, facts.mirror_available),
    | SourceVerdict::FetchMirror => (facts.s3_available, false),
    | SourceVerdict::NoOp | SourceVerdict::FailMissing => (facts.s3_available, facts.mirror_available),
  };
  SourceFacts { already_local: complete, offline: facts.offline, s3_available, mirror_available }
}
