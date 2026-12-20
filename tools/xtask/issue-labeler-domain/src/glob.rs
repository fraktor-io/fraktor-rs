// SPDX-License-Identifier: Apache-2.0
use alloc::vec;
use alloc::vec::Vec;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Token {
  Literal(u8),
  Star,
  DoubleStar,
  DoubleStarSlash,
}

fn tokenize(pattern: &str) -> Vec<Token> {
  let bytes = pattern.as_bytes();
  let mut tokens = Vec::with_capacity(bytes.len());
  let mut i = 0;
  while i < bytes.len() {
    if bytes[i..].starts_with(b"**/") {
      tokens.push(Token::DoubleStarSlash);
      i += 3;
    } else if bytes[i..].starts_with(b"**") {
      tokens.push(Token::DoubleStar);
      i += 2;
    } else if bytes[i] == b'*' {
      tokens.push(Token::Star);
      i += 1;
    } else {
      tokens.push(Token::Literal(bytes[i]));
      i += 1;
    }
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
      | Token::Literal(byte) => {
        for j in 0..n {
          if dp[j] && text[j] == byte {
            next[j + 1] = true;
          }
        }
      },
      | Token::Star => {
        let mut active = false;
        for j in 0..=n {
          if dp[j] {
            active = true;
          }
          if active {
            next[j] = true;
          }
          if j < n && text[j] == b'/' {
            active = false;
          }
        }
      },
      | Token::DoubleStar => {
        let mut active = false;
        for j in 0..=n {
          if dp[j] {
            active = true;
          }
          if active {
            next[j] = true;
          }
        }
      },
      | Token::DoubleStarSlash => {
        let mut seen = false;
        for j in 0..=n {
          if dp[j] {
            next[j] = true;
            seen = true;
          }
          if seen && j < n && text[j] == b'/' {
            next[j + 1] = true;
          }
        }
      },
    }
    dp = next;
  }

  dp[n]
}
