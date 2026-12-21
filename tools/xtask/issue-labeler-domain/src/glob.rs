// SPDX-License-Identifier: Apache-2.0
use alloc::vec;
use alloc::vec::Vec;

use crate::glob_token::GlobToken;

/// Parses the next glob token starting at `idx` in `pattern`, returning `(token, next_idx)`.
///
/// Precedence at `idx`:
/// 1. `**/` -> `GlobToken::DoubleStarSlash`, advancing by 3
/// 2. `**`  -> `GlobToken::DoubleStar`, advancing by 2
/// 3. `*`   -> `GlobToken::Star`, advancing by 1
/// 4. any other byte `b` -> `GlobToken::Literal(b)`, advancing by 1
#[must_use]
pub fn next_glob_token(pattern: &[u8], idx: usize) -> Option<(GlobToken, usize)> {
  let len = pattern.len();
  if idx >= len {
    return None;
  }
  let b0 = pattern[idx];
  if b0 == b'*' {
    let rem = len - idx;
    if rem >= 2 && pattern[idx + 1] == b'*' {
      if rem >= 3 && pattern[idx + 2] == b'/' {
        return Some((GlobToken::DoubleStarSlash, idx + 3));
      }
      return Some((GlobToken::DoubleStar, idx + 2));
    }
    return Some((GlobToken::Star, idx + 1));
  }
  Some((GlobToken::Literal(b0), idx + 1))
}

/// Pure DP transition for `GlobToken::Literal(byte)` at a single text byte `ch`.
#[must_use]
pub fn step_literal(prev_dp: bool, byte: u8, ch: u8) -> bool {
  prev_dp && ch == byte
}

/// Pure DP transition for `GlobToken::Star` at position `j`, returning `(next_dp_j, next_active)`.
///
/// `*` propagates across any byte except `/`, where `next_active` resets to `false`.
#[must_use]
pub fn step_star(active: bool, dp_j: bool, has_char: bool, ch: u8) -> (bool, bool) {
  let active_here = active || dp_j;
  let next_active = if has_char && ch == b'/' { false } else { active_here };
  (active_here, next_active)
}

/// Pure DP transition for `GlobToken::DoubleStar` at position `j`, returning `(next_dp_j, next_active)`.
///
/// `**` propagates unconditionally across all bytes including `/`.
#[must_use]
pub fn step_double_star(active: bool, dp_j: bool) -> (bool, bool) {
  let active_here = active || dp_j;
  (active_here, active_here)
}

/// Pure DP transition for `GlobToken::DoubleStarSlash` at position `j`, returning
/// `(mark_j, mark_next, next_seen)`.
///
/// `mark_j` matches zero directories when `dp_j` holds; `mark_next` matches `<anything>/`
/// whenever a prior or current match has been seen and the current byte is `/`.
#[must_use]
pub fn step_double_star_slash(seen: bool, dp_j: bool, has_char: bool, ch: u8) -> (bool, bool, bool) {
  let next_seen = seen || dp_j;
  let mark_next = next_seen && has_char && ch == b'/';
  (dp_j, mark_next, next_seen)
}

fn tokenize(pattern: &str) -> Vec<GlobToken> {
  let bytes = pattern.as_bytes();
  let mut tokens = Vec::with_capacity(bytes.len());
  let mut i = 0;
  while let Some((token, next_i)) = next_glob_token(bytes, i) {
    tokens.push(token);
    i = next_i;
  }
  tokens
}

/// Matches `path` against a `.github/labeler.yml` glob `pattern`.
///
/// Uses the exact same semantics as `.github/workflows/labeler.yml`:
/// - `**/` matches zero or more directories (`""` or `<anything>/`)
/// - `**` matches any sequence of bytes including `/`
/// - `*` matches any sequence of bytes except `/`
/// - All other bytes match literally.
#[must_use]
pub fn matches_glob(pattern: &str, path: &str) -> bool {
  let tokens = tokenize(pattern);
  let text = path.as_bytes();
  let n = text.len();

  let mut dp = vec![false; n + 1];
  dp[0] = true;

  for token in tokens {
    let mut next = vec![false; n + 1];
    match token {
      | GlobToken::Literal(byte) => {
        for j in 0..n {
          if step_literal(dp[j], byte, text[j]) {
            next[j + 1] = true;
          }
        }
      },
      | GlobToken::Star => {
        let mut active = false;
        for j in 0..=n {
          let (has_char, ch) = if j < n { (true, text[j]) } else { (false, 0) };
          let (matched, next_active) = step_star(active, dp[j], has_char, ch);
          next[j] = matched;
          active = next_active;
        }
      },
      | GlobToken::DoubleStar => {
        let mut active = false;
        for j in 0..=n {
          let (matched, next_active) = step_double_star(active, dp[j]);
          next[j] = matched;
          active = next_active;
        }
      },
      | GlobToken::DoubleStarSlash => {
        let mut seen = false;
        for j in 0..=n {
          let (has_char, ch) = if j < n { (true, text[j]) } else { (false, 0) };
          let (mark_j, mark_next, next_seen) = step_double_star_slash(seen, dp[j], has_char, ch);
          if mark_j {
            next[j] = true;
          }
          if mark_next {
            next[j + 1] = true;
          }
          seen = next_seen;
        }
      },
    }
    dp = next;
  }

  dp[n]
}
