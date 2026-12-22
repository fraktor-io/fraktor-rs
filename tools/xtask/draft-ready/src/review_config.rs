// SPDX-License-Identifier: Apache-2.0

/// Default automated reviewer required on Draft PRs when `DRAFT_READY_REQUIRED_REVIEWERS` is empty.
/// `.coderabbit.yaml` enables `auto_review.drafts: true` for `main`.
pub const DEFAULT_REQUIRED_REVIEWERS: &[&str] = &["CodeRabbit"];

/// Known automated reviewer check names whose `SKIPPED` conclusion (for example, path-filtered or
/// rate-limited skips) is terminal-acceptable rather than a failure.
pub const KNOWN_AUTOMATED_REVIEWERS: &[&str] = &["CodeRabbit", "Cursor Bugbot", "Codex", "Sourcery review"];

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReviewConfig {
  Valid(Vec<String>),
  Invalid,
}

impl ReviewConfig {
  pub fn default_reviewers() -> Self {
    Self::Valid(DEFAULT_REQUIRED_REVIEWERS.iter().map(|s| (*s).to_owned()).collect())
  }

  pub fn parse(raw: &str) -> Self {
    if raw.is_empty() {
      return Self::default_reviewers();
    }
    if raw.bytes().any(|b| b.is_ascii_control()) {
      return Self::Invalid;
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
      return Self::Invalid;
    }
    if trimmed.eq_ignore_ascii_case("none") {
      return Self::Valid(Vec::new());
    }
    let mut reviewers: Vec<String> = Vec::new();
    for part in raw.split(',') {
      let name = part.trim();
      if name.is_empty() || name.eq_ignore_ascii_case("none") {
        return Self::Invalid;
      }
      if !reviewers.iter().any(|existing| existing.eq_ignore_ascii_case(name)) {
        reviewers.push(name.to_owned());
      }
    }
    if reviewers.is_empty() {
      Self::Invalid
    } else {
      Self::Valid(reviewers)
    }
  }

  pub fn is_valid(&self) -> bool {
    matches!(self, Self::Valid(_))
  }

  pub fn required(&self) -> &[String] {
    match self {
      | Self::Valid(list) => list,
      | Self::Invalid => &[],
    }
  }

  pub fn is_automated_reviewer(&self, name: &str) -> bool {
    KNOWN_AUTOMATED_REVIEWERS.contains(&name) || self.required().iter().any(|configured| configured == name)
  }
}
