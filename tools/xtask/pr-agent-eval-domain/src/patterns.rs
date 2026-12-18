// SPDX-License-Identifier: Apache-2.0
//! The four non-finding patterns of #1117. Each is a case-insensitive regular expression in the
//! issue; this is a literal matcher for exactly those expressions, so the crate stays free of
//! dependencies. The first three read the finding text and the fourth reads its header.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NonFinding {
  /// `no (clear )?bug|no discrepancy|no change is required|rather than a (correctness )?bug|minor
  /// robustness concern`
  SelfRetraction,
  /// `hypothesis: requires|this is a hypothesis`
  HypothesisLabel,
  /// ``\b(confirm|verify|ensure) (whether|that|the|no|this|which|`)|worth verifying|verify no later
  /// use``
  ConfirmRequest,
  /// `^possible (issue|bug)$`
  GenericHeader,
}

const RETRACTION: [&str; 7] = [
  "no bug",
  "no clear bug",
  "no discrepancy",
  "no change is required",
  "rather than a bug",
  "rather than a correctness bug",
  "minor robustness concern",
];
const HYPOTHESIS: [&str; 2] = ["hypothesis: requires", "this is a hypothesis"];
const VERBS: [&str; 3] = ["confirm ", "verify ", "ensure "];
const OBJECTS: [&str; 7] = ["whether", "that", "the", "no", "this", "which", "`"];
const CONFIRM: [&str; 2] = ["worth verifying", "verify no later use"];
const HEADERS: [&str; 2] = ["possible issue", "possible bug"];

impl NonFinding {
  pub const ALL: [Self; 4] = [Self::SelfRetraction, Self::HypothesisLabel, Self::ConfirmRequest, Self::GenericHeader];

  pub const fn code(self) -> &'static str {
    match self {
      | Self::SelfRetraction => "self_retraction",
      | Self::HypothesisLabel => "hypothesis_label",
      | Self::ConfirmRequest => "confirm_request",
      | Self::GenericHeader => "generic_header",
    }
  }

  pub fn matches(self, header: &str, text: &str) -> bool {
    match self {
      | Self::SelfRetraction => RETRACTION.iter().any(|p| find(text, p)),
      | Self::HypothesisLabel => HYPOTHESIS.iter().any(|p| find(text, p)),
      | Self::ConfirmRequest => confirm_request(text),
      | Self::GenericHeader => {
        let header = header.strip_suffix('\n').unwrap_or(header);
        HEADERS.iter().any(|p| prefix_len(header, p) == Some(header.len()))
      },
    }
  }
}

/// Matches a finding against any of the four patterns.
pub fn non_finding(header: &str, text: &str) -> bool {
  NonFinding::ALL.iter().any(|p| p.matches(header, text))
}

fn confirm_request(text: &str) -> bool {
  CONFIRM.iter().any(|p| find(text, p))
    || text.char_indices().any(|(at, _)| {
      word_start(text, at)
        && VERBS.iter().any(|verb| {
          prefix_len(&text[at..], verb)
            .is_some_and(|len| OBJECTS.iter().any(|object| prefix_len(&text[at + len..], object).is_some()))
        })
    })
}

fn word_start(text: &str, at: usize) -> bool {
  text[..at].chars().next_back().is_none_or(|c| !(c.is_alphanumeric() || c == '_'))
}

fn find(text: &str, needle: &str) -> bool {
  text.char_indices().any(|(at, _)| prefix_len(&text[at..], needle).is_some())
}

/// Byte length of the prefix of `text` that equals the ASCII lowercase `needle` ignoring case.
fn prefix_len(text: &str, needle: &str) -> Option<usize> {
  let mut chars = text.char_indices();
  for expected in needle.chars() {
    let (_, c) = chars.next()?;
    let mut lower = c.to_lowercase();
    if lower.next() != Some(expected) || lower.next().is_some() {
      return None;
    }
  }
  Some(chars.next().map_or(text.len(), |(at, _)| at))
}
