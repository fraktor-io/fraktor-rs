// SPDX-License-Identifier: Apache-2.0

#[cfg(test)]
#[path = "actor_system_name_generator_test.rs"]
mod tests;

use super::ActorSystemNameInput;
use crate::rng::SplitMix64;

/// Leading ASCII alnum boundary characters (on, just inside, and just outside each range).
const LEADING_BOUNDARY_CHARS: [char; 28] = [
  '/', '0', '1', '8', '9', ':', '@', 'A', 'B', 'Y', 'Z', '[', '`', 'a', 'b', 'y', 'z', '{', ',', '-', '.', '^', '_',
  ' ', '\t', '\n', '\0', '\x7F',
];

/// Valid ASCII alphanumeric characters covering range endpoints and interior representatives.
const VALID_LEAD_CHARS: [char; 18] =
  ['0', '1', '5', '8', '9', 'A', 'B', 'M', 'Y', 'Z', 'a', 'b', 'm', 'y', 'z', 'c', 'K', '7'];

/// Valid inner characters (`[a-zA-Z0-9-_]`) with emphasis on boundaries and `-` / `_`.
const VALID_INNER_CHARS: [char; 20] =
  ['0', '1', '8', '9', 'A', 'B', 'Y', 'Z', 'a', 'b', 'y', 'z', '-', '_', '-', '_', 'm', 'M', '5', '-'];

/// Disallowed characters just outside allowed ASCII ranges and across Unicode planes.
const INVALID_BOUNDARY_CHARS: [char; 24] = [
  '/', ':', '@', '[', '`', '{', ',', '.', '^', ' ', '\t', '\n', '\r', '\0', '$', '%', '+', '*', '\x7F', '\u{0080}',
  '\u{00E9}', '\u{0660}', '\u{FF10}', '\u{FF41}',
];

/// Deterministic parse-boundary generator for `ActorSystemName`.
///
/// Draws inputs just inside, on, and just outside every catalogued bound:
/// empty string, length-1 names, ASCII range endpoints (`0..=9`, `A..=Z`, `a..=z`),
/// leading vs inner `-` and `_`, trailing `-` / `_`, disallowed ASCII neighbors,
/// non-ASCII Unicode letters/digits, and long names with valid or single-defect positions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ActorSystemNameGenerator;

impl ActorSystemNameGenerator {
  /// Returns a fixed deterministic corpus covering every catalogued boundary.
  #[must_use]
  pub fn boundary_corpus() -> Vec<ActorSystemNameInput> {
    let mut items = vec![ActorSystemNameInput::new("")];
    for ch in LEADING_BOUNDARY_CHARS {
      items.push(ActorSystemNameInput::new(ch.to_string()));
      items.push(ActorSystemNameInput::new(format!("{ch}a")));
      items.push(ActorSystemNameInput::new(format!("a{ch}")));
      items.push(ActorSystemNameInput::new(format!("a{ch}z")));
    }
    for ch in ['\u{0080}', '\u{00E9}', '\u{0660}', '\u{FF10}', '\u{FF21}', '\u{FF41}', '\u{1D400}'] {
      items.push(ActorSystemNameInput::new(ch.to_string()));
      items.push(ActorSystemNameInput::new(format!("{ch}a")));
      items.push(ActorSystemNameInput::new(format!("a{ch}")));
    }
    for extra in [
      "a-",
      "a_",
      "a--",
      "a__",
      "0-9_A-Z_a-z",
      "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_",
      "-trailing-",
      "_trailing_",
      "valid-name-with-trailing-",
      "valid_name_with_trailing_",
    ] {
      items.push(ActorSystemNameInput::new(extra));
    }
    items.push(ActorSystemNameInput::new("a".repeat(128)));
    items.push(ActorSystemNameInput::new(format!("{} ", "a".repeat(127))));
    items
  }

  /// Generates one boundary-biased `ActorSystemNameInput` from `rng`.
  #[must_use]
  pub fn generate(rng: &mut SplitMix64) -> ActorSystemNameInput {
    match rng.next_usize(10) {
      | 0 => ActorSystemNameInput::new(""),
      | 1 => draw_single_char_boundary(rng),
      | 2 | 3 => draw_valid_name(rng, 1, 24),
      | 4 => draw_leading_symbol_or_invalid(rng),
      | 5 => draw_valid_with_one_inner_defect(rng),
      | 6 => draw_trailing_hyphen_or_underscore(rng),
      | 7 => draw_unicode_boundary(rng),
      | 8 => draw_long_name_boundary(rng),
      | _ => draw_mixed_ascii_boundary(rng),
    }
  }

  /// Generates a batch of `count` boundary-biased inputs.
  #[must_use]
  pub fn generate_batch(rng: &mut SplitMix64, count: usize) -> Vec<ActorSystemNameInput> {
    (0..count).map(|_| Self::generate(rng)).collect()
  }
}

fn draw_single_char_boundary(rng: &mut SplitMix64) -> ActorSystemNameInput {
  let ch = if rng.next_bool() {
    *rng.choose(&LEADING_BOUNDARY_CHARS).expect("non-empty leading chars")
  } else {
    *rng.choose(&INVALID_BOUNDARY_CHARS).expect("non-empty invalid chars")
  };
  ActorSystemNameInput::new(ch.to_string())
}

fn draw_valid_name(rng: &mut SplitMix64, min_len: usize, max_len: usize) -> ActorSystemNameInput {
  let len = rng.next_range_u64(min_len as u64, max_len as u64) as usize;
  let mut out = String::with_capacity(len);
  out.push(*rng.choose(&VALID_LEAD_CHARS).expect("non-empty lead chars"));
  for _ in 1..len {
    out.push(*rng.choose(&VALID_INNER_CHARS).expect("non-empty inner chars"));
  }
  ActorSystemNameInput::new(out)
}

fn draw_leading_symbol_or_invalid(rng: &mut SplitMix64) -> ActorSystemNameInput {
  let first = match rng.next_usize(4) {
    | 0 => '-',
    | 1 => '_',
    | _ => *rng.choose(&INVALID_BOUNDARY_CHARS).expect("non-empty invalid chars"),
  };
  let tail_len = rng.next_usize(12);
  let mut out = String::with_capacity(1 + tail_len);
  out.push(first);
  for _ in 0..tail_len {
    out.push(*rng.choose(&VALID_INNER_CHARS).expect("non-empty inner chars"));
  }
  ActorSystemNameInput::new(out)
}

fn draw_valid_with_one_inner_defect(rng: &mut SplitMix64) -> ActorSystemNameInput {
  let mut chars: Vec<char> = draw_valid_name(rng, 2, 16).into_string().chars().collect();
  let pos = 1 + rng.next_usize(chars.len() - 1);
  chars[pos] = *rng.choose(&INVALID_BOUNDARY_CHARS).expect("non-empty invalid chars");
  ActorSystemNameInput::new(chars.into_iter().collect::<String>())
}

fn draw_trailing_hyphen_or_underscore(rng: &mut SplitMix64) -> ActorSystemNameInput {
  let mut out = draw_valid_name(rng, 1, 10).into_string();
  let count = rng.next_usize(3) + 1;
  for _ in 0..count {
    out.push(if rng.next_bool() { '-' } else { '_' });
  }
  ActorSystemNameInput::new(out)
}

fn draw_unicode_boundary(rng: &mut SplitMix64) -> ActorSystemNameInput {
  let unicode = ['\u{0080}', '\u{00E9}', '\u{0660}', '\u{FF10}', '\u{FF21}', '\u{FF41}', '\u{1D400}', '\u{3042}'];
  let bad = *rng.choose(&unicode).expect("non-empty unicode chars");
  let mut chars: Vec<char> = draw_valid_name(rng, 1, 8).into_string().chars().collect();
  let pos = rng.next_usize(chars.len() + 1);
  chars.insert(pos, bad);
  ActorSystemNameInput::new(chars.into_iter().collect::<String>())
}

fn draw_long_name_boundary(rng: &mut SplitMix64) -> ActorSystemNameInput {
  let len = *rng.choose(&[63_usize, 64, 65, 127, 128, 129, 255, 256]).expect("non-empty lengths");
  let mut chars: Vec<char> = draw_valid_name(rng, len, len).into_string().chars().collect();
  if rng.next_bool() {
    let pos = match rng.next_usize(3) {
      | 0 => 0,
      | 1 => chars.len() / 2,
      | _ => chars.len() - 1,
    };
    chars[pos] = *rng.choose(&INVALID_BOUNDARY_CHARS).expect("non-empty invalid chars");
  }
  ActorSystemNameInput::new(chars.into_iter().collect::<String>())
}

fn draw_mixed_ascii_boundary(rng: &mut SplitMix64) -> ActorSystemNameInput {
  let len = rng.next_usize(10);
  let mut out = String::with_capacity(len);
  for _ in 0..len {
    out.push(*rng.choose(&LEADING_BOUNDARY_CHARS).expect("non-empty boundary chars"));
  }
  ActorSystemNameInput::new(out)
}
