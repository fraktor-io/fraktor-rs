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
  /// The mirror may also be asked for the snapshot of the base commit, which has every trace that
  /// did not change since (#4205).
  pub seed_available:   bool,
  /// The caller allows Quint to write the traces that no source has (#4205).
  pub may_generate:     bool,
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
  /// Ask the mirror for the snapshot of the base commit.
  SeedMirror,
  /// Run Quint, which needs no network.
  Generate,
  /// Traces are missing, and no source is left.
  FailMissing,
}

fn without_a_source(facts: SourceFacts) -> SourceVerdict {
  if facts.may_generate {
    SourceVerdict::Generate
  } else {
    SourceVerdict::FailMissing
  }
}

/// Chooses the next source: none when nothing is missing, then the bucket, the mirror, the snapshot
/// of the base commit, and at last Quint.
pub fn source_verdict(facts: SourceFacts) -> SourceVerdict {
  if facts.already_local {
    SourceVerdict::NoOp
  } else if facts.offline {
    without_a_source(facts)
  } else if facts.s3_available {
    SourceVerdict::FetchS3
  } else if facts.mirror_available {
    SourceVerdict::FetchMirror
  } else if facts.seed_available {
    SourceVerdict::SeedMirror
  } else {
    without_a_source(facts)
  }
}

/// The facts after the source that `asked` names has answered. That source is used up. `complete`
/// says whether every wanted trace is local now.
pub fn advance(facts: SourceFacts, asked: SourceVerdict, complete: bool) -> SourceFacts {
  let left = SourceFacts { already_local: complete, ..facts };
  match asked {
    | SourceVerdict::FetchS3 => SourceFacts { s3_available: false, ..left },
    | SourceVerdict::FetchMirror => SourceFacts { mirror_available: false, ..left },
    | SourceVerdict::SeedMirror => SourceFacts { seed_available: false, ..left },
    | SourceVerdict::Generate => SourceFacts { may_generate: false, ..left },
    | SourceVerdict::NoOp | SourceVerdict::FailMissing => left,
  }
}
