// SPDX-License-Identifier: Apache-2.0

#[cfg(test)]
#[path = "actor_system_name_input_test.rs"]
mod tests;

use crate::{corpus::SequenceCodec, shrink::Shrinkable};

/// Candidate actor system name fed across the `ActorSystemName` parse boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorSystemNameInput {
  value: String,
}

impl ActorSystemNameInput {
  /// Wraps `value` as an `ActorSystemName` parse-boundary input.
  #[must_use]
  pub fn new(value: impl Into<String>) -> Self {
    Self { value: value.into() }
  }

  /// Returns the candidate system name string slice.
  #[must_use]
  pub fn as_str(&self) -> &str {
    &self.value
  }

  /// Consumes this wrapper and returns the inner string.
  #[must_use]
  pub fn into_string(self) -> String {
    self.value
  }
}

fn is_strictly_smaller(candidate: &str, current: &str) -> bool {
  (candidate.len(), candidate.as_bytes()) < (current.len(), current.as_bytes())
}

fn push_unique_smaller(out: &mut Vec<ActorSystemNameInput>, current: &str, candidate: String) {
  if !is_strictly_smaller(&candidate, current) {
    return;
  }
  let wrapped = ActorSystemNameInput::new(candidate);
  if !out.contains(&wrapped) {
    out.push(wrapped);
  }
}

fn simpler_char(ch: char) -> Option<char> {
  match ch {
    | 'b'..='z' => Some('a'),
    | 'B'..='Z' => Some('A'),
    | '1'..='9' => Some('0'),
    | c if !c.is_ascii() => Some('a'),
    | _ => None,
  }
}

impl Shrinkable for ActorSystemNameInput {
  fn shrink_candidates(&self) -> Vec<Self> {
    let chars: Vec<char> = self.value.chars().collect();
    if chars.is_empty() {
      return Vec::new();
    }
    let mut out = Vec::new();
    push_unique_smaller(&mut out, &self.value, String::new());
    if chars.len() > 1 {
      let mid = chars.len() / 2;
      push_unique_smaller(&mut out, &self.value, chars[..mid].iter().collect());
      push_unique_smaller(&mut out, &self.value, chars[mid..].iter().collect());
    }
    for skip in 0..chars.len() {
      let shortened: String =
        chars.iter().enumerate().filter_map(|(idx, ch)| if idx == skip { None } else { Some(*ch) }).collect();
      push_unique_smaller(&mut out, &self.value, shortened);
    }
    for (idx, &ch) in chars.iter().enumerate() {
      if let Some(replacement) = simpler_char(ch) {
        let mut modified = chars.clone();
        modified[idx] = replacement;
        push_unique_smaller(&mut out, &self.value, modified.into_iter().collect());
      }
    }
    out
  }
}

impl SequenceCodec for ActorSystemNameInput {
  fn encode_line(&self) -> String {
    self.value.encode_line()
  }

  fn decode_line(line: &str) -> Result<Self, String> {
    String::decode_line(line).map(Self::new)
  }
}
