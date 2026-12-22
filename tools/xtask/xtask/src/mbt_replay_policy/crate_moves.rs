// SPDX-License-Identifier: Apache-2.0
//! Replay-record and fixture-byte rewriting helpers for `xtask mbt-replay-policy` (#2184).

use std::collections::{BTreeMap, BTreeSet};

use crate::crate_moves::rewrite_path;

use super::registry::ReplayRecord;

#[cfg(test)]
#[path = "crate_moves_test.rs"]
mod tests;

/// Rewrite the path-bearing fields of a `ReplayRecord` using `moves`.
pub(super) fn rewrite_replay_record(rec: &ReplayRecord, moves: &BTreeMap<String, String>) -> ReplayRecord {
  let fixture_paths: Vec<String> =
    rec.fixture_paths.iter().map(|path| rewrite_path(path, moves)).collect::<BTreeSet<_>>().into_iter().collect();
  ReplayRecord {
    path: rec.path.clone(),
    mode: rec.mode.clone(),
    spec: rec.spec.as_deref().map(|path| rewrite_path(path, moves)),
    test: rec.test.clone(),
    generator: rec.generator.as_deref().map(|path| rewrite_path(path, moves)),
    fixture_paths,
    raw_exception_kind: rec.raw_exception_kind.clone(),
    raw_exception_reason: rec.raw_exception_reason.clone(),
  }
}

fn is_crate_ident_byte(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-'
}

fn is_fixture_path_end_boundary(bytes: &[u8], after: usize) -> bool {
  after == bytes.len()
    || bytes[after] == b'/'
    || matches!(bytes[after], b'"' | b'\'' | b' ' | b'\t' | b'\n' | b'\r' | b',' | b'}' | b']' | b')')
}

/// Rewrite moved crate directory prefixes inside raw fixture bytes on path boundaries.
pub(super) fn rewrite_fixture_bytes(base_bytes: &[u8], moves: &BTreeMap<String, String>) -> Vec<u8> {
  if moves.is_empty() {
    return base_bytes.to_vec();
  }
  let mut pairs: Vec<(&[u8], &[u8])> = moves.iter().map(|(old, new)| (old.as_bytes(), new.as_bytes())).collect();
  pairs.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then_with(|| a.0.cmp(b.0)));

  let mut out = Vec::with_capacity(base_bytes.len());
  let mut idx = 0;
  while idx < base_bytes.len() {
    let start_ok = idx == 0 || !is_crate_ident_byte(base_bytes[idx - 1]);
    let matched = if start_ok {
      pairs.iter().find(|(old_b, _)| {
        base_bytes[idx..].starts_with(old_b) && is_fixture_path_end_boundary(base_bytes, idx + old_b.len())
      })
    } else {
      None
    };
    if let Some((old_b, new_b)) = matched {
      out.extend_from_slice(new_b);
      idx += old_b.len();
    } else {
      out.push(base_bytes[idx]);
      idx += 1;
    }
  }
  out
}

/// Return true iff rewriting crate paths in `base_bytes` produces `head_bytes` byte-for-byte.
pub(super) fn fixtures_match_after_move(
  base_bytes: &[u8],
  head_bytes: &[u8],
  moves: &BTreeMap<String, String>,
) -> bool {
  rewrite_fixture_bytes(base_bytes, moves) == head_bytes
}
