// SPDX-License-Identifier: Apache-2.0
//! Decisions of the advisory Claude review workflow (`claude-review.yml`, added by a follow-up).
//!
//! `decide` holds every reason the workflow may skip a review and is proved in Lean
//! (`tools/lean/ClaudeReview.lean`). The string helpers bind the path scope, the head marker and
//! the text that may be published to one definition each.
#![no_std]
extern crate alloc;

use alloc::{format, string::String};

/// The event that started the run.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Trigger {
  Opened,
  ReadyForReview,
  Comment,
}

/// `author_association` of the comment that asked for a review.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Association {
  Owner,
  Member,
  Collaborator,
  Other,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Decision {
  Review,
  NoKey,
  NotPullRequest,
  NotRequested,
  Unauthorized,
  Fork,
  OutOfScope,
  Reviewed,
}

/// Everything the gate observes. `in_scope` and `reviewed` are read from the pull request that
/// `same_repository` was read from.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Request {
  pub trigger: Trigger,
  pub association: Association,
  pub key_present: bool,
  pub on_pull_request: bool,
  pub mentioned: bool,
  pub same_repository: bool,
  pub in_scope: bool,
  pub reviewed: bool,
}

/// Repository owners, members and collaborators may ask for a review. The action itself then
/// refuses an actor without write access.
pub fn writer(association: Association) -> bool {
  matches!(association, Association::Owner | Association::Member | Association::Collaborator)
}

/// Reviews only a same-repository pull request while the API key is configured. An explicit
/// request needs a writer's `@claude` comment. An automatic run needs a scoped change and a head
/// that has no summary yet.
pub fn decide(request: Request) -> Decision {
  if !request.key_present {
    Decision::NoKey
  } else if !request.on_pull_request {
    Decision::NotPullRequest
  } else {
    match request.trigger {
      | Trigger::Comment => {
        if !request.mentioned {
          Decision::NotRequested
        } else if !writer(request.association) {
          Decision::Unauthorized
        } else if !request.same_repository {
          Decision::Fork
        } else {
          Decision::Review
        }
      },
      | Trigger::Opened | Trigger::ReadyForReview => {
        if !request.same_repository {
          Decision::Fork
        } else if !request.in_scope {
          Decision::OutOfScope
        } else if request.reviewed {
          Decision::Reviewed
        } else {
          Decision::Review
        }
      },
    }
  }
}

impl Decision {
  pub const ALL: [Self; 8] = [
    Self::Review,
    Self::NoKey,
    Self::NotPullRequest,
    Self::NotRequested,
    Self::Unauthorized,
    Self::Fork,
    Self::OutOfScope,
    Self::Reviewed,
  ];

  pub const fn code(self) -> &'static str {
    match self {
      | Self::Review => "review",
      | Self::NoKey => "no_key",
      | Self::NotPullRequest => "not_pull_request",
      | Self::NotRequested => "not_requested",
      | Self::Unauthorized => "unauthorized",
      | Self::Fork => "fork",
      | Self::OutOfScope => "out_of_scope",
      | Self::Reviewed => "reviewed",
    }
  }

  /// The notice shown on the run page. No variant carries runtime text.
  pub const fn notice(self) -> &'static str {
    match self {
      | Self::Review => "the advisory review runs",
      | Self::NoKey => "ANTHROPIC_API_KEY is not configured, so the advisory review is skipped",
      | Self::NotPullRequest => "the comment is not on a pull request",
      | Self::NotRequested => "the comment does not mention @claude",
      | Self::Unauthorized => "only an owner, member or collaborator may request a review",
      | Self::Fork => "fork pull requests are not reviewed",
      | Self::OutOfScope => "the pull request changes no reviewed path",
      | Self::Reviewed => "this head was already reviewed",
    }
  }
}

/// Paths whose change starts an automatic review. `on.pull_request.paths` must equal this list.
pub const SCOPE: [&str; 7] = [
  "crates/**/*.rs",
  "specs/quint/**/*.qnt",
  "tools/lean/**/*.lean",
  "tools/xtask/**/*.rs",
  "tools/syn-check/**/*.rs",
  ".github/workflows/*.yml",
  "Cargo.toml",
];

/// GitHub's path filter syntax as used by `SCOPE`: `**/` is any run of directories, `*` any run
/// of characters within one path segment.
pub fn glob(pattern: &[u8], path: &[u8]) -> bool {
  if let Some(rest) = pattern.strip_prefix(b"**/") {
    return glob(rest, path)
      || path.iter().position(|&c| c == b'/').is_some_and(|slash| glob(pattern, &path[slash + 1..]));
  }
  match pattern.split_first() {
    | None => path.is_empty(),
    | Some((b'*', rest)) => (0..=path.len()).take_while(|&i| i == 0 || path[i - 1] != b'/').any(|i| glob(rest, &path[i..])),
    | Some((c, rest)) => path.first() == Some(c) && glob(rest, &path[1..]),
  }
}

pub fn in_scope(path: &str) -> bool {
  SCOPE.iter().any(|pattern| glob(pattern.as_bytes(), path.as_bytes()))
}

/// Only comments by the workflow token count as an earlier summary.
pub const BOT: &str = "github-actions[bot]";
const MARKER_OPEN: &str = "<!-- claude-review sha=";
const MARKER_CLOSE: &str = " -->";

pub fn is_sha(text: &str) -> bool {
  text.len() == 40 && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// A summary marks `sha` only by its first line, which `sanitize` keeps the model from writing.
pub fn marks(login: &str, body: &str, sha: &str) -> bool {
  login == BOT
    && is_sha(sha)
    && body.lines().next().and_then(|line| line.strip_prefix(MARKER_OPEN)?.strip_suffix(MARKER_CLOSE)) == Some(sha)
}

const SECRET_PREFIXES: [&str; 7] = ["ghp_", "gho_", "ghu_", "ghs_", "ghr_", "github_pat_", "sk-ant-"];
/// GitHub rejects a comment body above 65,536 characters.
pub const LIMIT: usize = 60_000;

/// Redacts token-shaped words, disarms HTML comments (and so any marker), and caps the length.
pub fn sanitize(text: &str) -> String {
  let mut out = String::with_capacity(text.len().min(LIMIT));
  let mut rest = text;
  while let Some(c) = rest.chars().next() {
    if rest.starts_with("<!--") {
      out.push_str("&lt;!--");
      rest = &rest[4..];
    } else if SECRET_PREFIXES.iter().any(|prefix| rest.starts_with(prefix)) {
      let end = rest.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-')).unwrap_or(rest.len());
      out.push_str("[redacted]");
      rest = &rest[end..];
    } else {
      out.push(c);
      rest = &rest[c.len_utf8()..];
    }
    if out.len() >= LIMIT {
      out.push_str("\n\n(truncated)");
      break;
    }
  }
  out
}

/// The published comment, or `None` when the review returned nothing to publish.
pub fn comment(sha: &str, summary: &str) -> Option<String> {
  let summary = sanitize(summary);
  if !is_sha(sha) || summary.trim().is_empty() {
    return None;
  }
  Some(format!(
    "{MARKER_OPEN}{sha}{MARKER_CLOSE}\n### Claude advisory review (non-blocking)\n\nReviewed head `{sha}`.\n\n{summary}\n"
  ))
}
