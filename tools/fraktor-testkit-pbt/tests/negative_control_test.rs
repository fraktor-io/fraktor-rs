// SPDX-License-Identifier: Apache-2.0

//! Negative-control tests verifying that seeded bugs in test-only models are
//! discovered deterministically, shrunk to minimal sequences, persisted to disk,
//! and replayed red with exact failure diagnostics.

use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
};

use fraktor_testkit_pbt::{
  corpus::{FailureRecord, SequenceCodec},
  rng::SplitMix64,
  runner::{PropertyConfig, ReplayError, SequenceRunner},
  shrink::Shrinkable,
};

static DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDirGuard {
  path: PathBuf,
}

impl TempDirGuard {
  fn create(prefix: &str) -> Self {
    let seq = DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-testkit-pbt-{prefix}-{}-{seq}", process::id()));
    fs::create_dir_all(&path).expect("create temporary test directory");
    Self { path }
  }

  fn child(&self, name: &str) -> PathBuf {
    self.path.join(name)
  }

  fn path(&self) -> &Path {
    &self.path
  }
}

impl Drop for TempDirGuard {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.path));
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DequeOp {
  PushFront(u8),
  PushBack(u8),
  PopFront,
  PopBack,
  MoveFrontToBack,
}

impl Shrinkable for DequeOp {
  fn shrink_candidates(&self) -> Vec<Self> {
    match *self {
      | Self::PushFront(value) => value.shrink_candidates().into_iter().map(Self::PushFront).collect(),
      | Self::PushBack(value) => value.shrink_candidates().into_iter().map(Self::PushBack).collect(),
      | Self::PopFront | Self::PopBack | Self::MoveFrontToBack => Vec::new(),
    }
  }
}

impl SequenceCodec for DequeOp {
  fn encode_line(&self) -> String {
    match *self {
      | Self::PushFront(value) => format!("push_front {value}"),
      | Self::PushBack(value) => format!("push_back {value}"),
      | Self::PopFront => "pop_front".to_owned(),
      | Self::PopBack => "pop_back".to_owned(),
      | Self::MoveFrontToBack => "move_front_to_back".to_owned(),
    }
  }

  fn decode_line(line: &str) -> Result<Self, String> {
    let parts: Vec<&str> = line.split_whitespace().collect();
    match parts.as_slice() {
      | ["push_front", value] => value.parse::<u8>().map(Self::PushFront).map_err(|err| format!("bad u8: {err}")),
      | ["push_back", value] => value.parse::<u8>().map(Self::PushBack).map_err(|err| format!("bad u8: {err}")),
      | ["pop_front"] => Ok(Self::PopFront),
      | ["pop_back"] => Ok(Self::PopBack),
      | ["move_front_to_back"] => Ok(Self::MoveFrontToBack),
      | _ => Err(format!("unknown DequeOp line `{line}`")),
    }
  }
}

fn generate_deque_ops(rng: &mut SplitMix64, steps: usize) -> Vec<DequeOp> {
  let mut ops = Vec::with_capacity(steps);
  for _ in 0..steps {
    let op = match rng.next_usize(5) {
      | 0 => DequeOp::PushFront(rng.next_u64_below(8) as u8),
      | 1 => DequeOp::PushBack(rng.next_u64_below(8) as u8),
      | 2 => DequeOp::PopFront,
      | 3 => DequeOp::PopBack,
      | _ => DequeOp::MoveFrontToBack,
    };
    ops.push(op);
  }
  ops
}

fn check_deque_model(ops: &[DequeOp], inject_bug: bool) -> Result<(), String> {
  let mut reference: Vec<u8> = Vec::new();
  let mut sut: Vec<u8> = Vec::new();

  for (step, &op) in ops.iter().enumerate() {
    match op {
      | DequeOp::PushFront(value) => {
        reference.insert(0, value);
        sut.insert(0, value);
      },
      | DequeOp::PushBack(value) => {
        reference.push(value);
        sut.push(value);
      },
      | DequeOp::PopFront => {
        if !reference.is_empty() {
          let want = reference.remove(0);
          let got = sut.remove(0);
          if got != want {
            return Err(format!("pop_front_mismatch at step {step}: expected {want}, got {got}"));
          }
        }
      },
      | DequeOp::PopBack => {
        if !reference.is_empty() {
          let want = reference.pop();
          let got = sut.pop();
          if got != want {
            return Err(format!("pop_back_mismatch at step {step}: expected {want:?}, got {got:?}"));
          }
        }
      },
      | DequeOp::MoveFrontToBack => {
        if reference.len() >= 2 {
          let front = reference.remove(0);
          reference.push(front);
          if inject_bug && front >= 3 {
            // Seeded defect: forgets to move the front element when its value >= 3.
          } else {
            let moved = sut.remove(0);
            sut.push(moved);
          }
        }
      },
    }

    if sut.last() != reference.last() {
      return Err(format!("back_mismatch at step {step}: expected {:?}, got {:?}", reference.last(), sut.last()));
    }
    if sut != reference {
      return Err(format!("order_mismatch at step {step}: expected {reference:?}, got {sut:?}"));
    }
  }
  Ok(())
}

#[test]
fn seeded_bug_is_found_shrunk_persisted_and_replayed_red() {
  let temp_dir = TempDirGuard::create("deque-neg");
  let persist_path = temp_dir.child("seeded_buggy_deque.pbt");

  let config = PropertyConfig::new("seeded_buggy_deque", 0x0000_0000_B060_1374)
    .with_cases(64)
    .with_steps_per_case(120)
    .with_persist_path(&persist_path);
  let runner = SequenceRunner::new(config);

  let outcome = runner
    .run_and_persist(generate_deque_ops, |ops| check_deque_model(ops, true))
    .expect_err("seeded bug must be detected");

  assert_eq!(outcome.record().original_len(), 120);
  assert_eq!(outcome.record().sequence().len(), 3, "minimal sequence should have length 3: {:?}", outcome.record());
  assert!(
    outcome.record().failure().contains("back_mismatch at step 2:"),
    "unexpected failure message: {}",
    outcome.record().failure()
  );
  assert_eq!(outcome.persisted_to(), Some(persist_path.as_path()));
  assert!(outcome.persistence_error().is_none());
  assert!(persist_path.is_file());

  // Confirm 1-minimality: dropping any single operation passes the buggy model.
  let minimal = outcome.record().sequence();
  for skip in 0..minimal.len() {
    let mut reduced = Vec::with_capacity(minimal.len() - 1);
    reduced.extend_from_slice(&minimal[..skip]);
    reduced.extend_from_slice(&minimal[skip + 1..]);
    assert!(
      check_deque_model(&reduced, true).is_ok(),
      "removing index {skip} from {minimal:?} still failed; sequence is not 1-minimal"
    );
  }

  // Persisted file replays red against the buggy model with the exact failure and length.
  let replay_red = SequenceRunner::replay_file::<DequeOp, _>(&persist_path, |ops| check_deque_model(ops, true));
  match replay_red {
    | Err(ReplayError::Reproduced { property, seed, minimal_len, recorded_failure, actual_failure }) => {
      assert_eq!(property, "seeded_buggy_deque");
      assert_eq!(seed, outcome.record().seed());
      assert_eq!(minimal_len, 3);
      assert!(actual_failure.contains("back_mismatch at step 2:"), "actual: {actual_failure}");
      assert_eq!(actual_failure, recorded_failure);
    },
    | other => panic!("expected ReplayError::Reproduced, got {other:?}"),
  }

  // Replaying the exact same persisted file against the fixed model passes cleanly.
  let replayed_green: FailureRecord<DequeOp> =
    SequenceRunner::replay_file(&persist_path, |ops| check_deque_model(ops, false))
      .expect("persisted minimal sequence must pass on the fixed model");
  assert_eq!(replayed_green.sequence().len(), 3);
  assert!(temp_dir.path().is_dir());
}

fn count_delimiter_pairs(bytes: &[u8]) -> usize {
  bytes.windows(2).filter(|pair| *pair == [0xFF, 0x00]).count()
}

fn check_chunk_split_invariance(chunks: &[Vec<u8>], inject_bug: bool) -> Result<(), String> {
  let joined: Vec<u8> = chunks.iter().flat_map(|chunk| chunk.iter().copied()).collect();
  let expected = count_delimiter_pairs(&joined);

  let mut observed = 0;
  let mut carry_ff = false;
  for chunk in chunks {
    for &byte in chunk {
      if carry_ff && byte == 0x00 {
        observed += 1;
      }
      carry_ff = byte == 0xFF;
    }
    if inject_bug {
      // Seeded defect: resets cross-chunk delimiter state at each chunk boundary.
      carry_ff = false;
    }
  }

  if observed != expected {
    return Err(format!("split_delimiter_missed: expected {expected} pair(s), observed {observed}"));
  }
  Ok(())
}

#[test]
fn seeded_byte_chunk_bug_shrinks_persists_and_replays_red() {
  let temp_dir = TempDirGuard::create("chunk-neg");
  let persist_path = temp_dir.child("seeded_chunk_split.pbt");

  let config = PropertyConfig::new("seeded_chunk_split", 0x0000_0000_C0DE_1377)
    .with_cases(64)
    .with_steps_per_case(24)
    .with_persist_path(&persist_path);
  let runner = SequenceRunner::new(config);

  let outcome = runner
    .run_and_persist(
      |rng, steps| {
        let alphabet = [0x00_u8, 0x01, 0x7F, 0xFF];
        (0..steps)
          .map(|_| {
            let len = rng.next_usize(5);
            (0..len).map(|_| *rng.choose(&alphabet).expect("non-empty alphabet")).collect::<Vec<u8>>()
          })
          .collect()
      },
      |chunks| check_chunk_split_invariance(chunks, true),
    )
    .expect_err("seeded chunk-split defect must be detected");

  assert_eq!(outcome.record().original_len(), 24);
  assert_eq!(outcome.record().sequence(), &[vec![0xFF_u8], vec![0x00_u8]]);
  assert_eq!(outcome.record().failure(), "split_delimiter_missed: expected 1 pair(s), observed 0");

  let replay_red =
    SequenceRunner::replay_file::<Vec<u8>, _>(&persist_path, |chunks| check_chunk_split_invariance(chunks, true));
  assert_eq!(
    replay_red,
    Err(ReplayError::Reproduced {
      property: "seeded_chunk_split".to_owned(),
      seed: outcome.record().seed(),
      minimal_len: 2,
      recorded_failure: "split_delimiter_missed: expected 1 pair(s), observed 0".to_owned(),
      actual_failure: "split_delimiter_missed: expected 1 pair(s), observed 0".to_owned(),
    })
  );

  let green =
    SequenceRunner::replay_file::<Vec<u8>, _>(&persist_path, |chunks| check_chunk_split_invariance(chunks, false))
      .expect("fixed chunk parser must pass replayed minimal chunks");
  assert_eq!(green.sequence(), &[vec![0xFF_u8], vec![0x00_u8]]);
}
