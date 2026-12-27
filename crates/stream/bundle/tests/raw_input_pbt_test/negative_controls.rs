// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Negative-control tests verifying that test-only mutants of chunk-split handling
//! fail chunk-split invariance and shrink to minimal failing chunkings via
//! `fraktor-testkit-pbt`, with persisted red/green deterministic replay.

use std::{
  env, fs,
  path::PathBuf,
  process, slice,
  sync::atomic::{AtomicU64, Ordering},
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::Framing;
use fraktor_stream_kernel_domain::compression::{Crc32, GzipHeaderDecision};
use fraktor_stream_testkit::testkit::LinearStreamProbe;
use fraktor_testkit_pbt::{
  corpus::FailureRecord,
  runner::{PropertyConfig, ReplayError, SequenceRunner},
};

use super::chunk_generators::{bs, chunks_to_byte_strings, gen_alphabet_chunks, gen_raw_byte_chunks, join_chunks};

static TEMP_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDirGuard {
  path: PathBuf,
}

impl TempDirGuard {
  fn create(prefix: &str) -> Self {
    let seq = TEMP_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-stream-raw-pbt-{prefix}-{}-{seq}", process::id()));
    fs::create_dir_all(&path).expect("create temp directory for negative control");
    Self { path }
  }

  fn child(&self, name: &str) -> PathBuf {
    self.path.join(name)
  }
}

impl Drop for TempDirGuard {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.path));
  }
}

fn assert_one_minimal<F>(minimal: &[Vec<u8>], mut check: F)
where
  F: FnMut(&[Vec<u8>]) -> Result<(), String>,
{
  for skip in 0..minimal.len() {
    let mut reduced = Vec::with_capacity(minimal.len() - 1);
    reduced.extend_from_slice(&minimal[..skip]);
    reduced.extend_from_slice(&minimal[skip + 1..]);
    assert!(
      check(&reduced).is_ok(),
      "removing chunk index {skip} from {minimal:?} still failed; chunking is not 1-minimal"
    );
  }
}

fn check_crc32_split_invariance(chunks: &[Vec<u8>], inject_reset_mutant: bool) -> Result<(), String> {
  let joined = join_chunks(chunks);
  let single = Crc32::new().update(&joined).value();

  let mut incremental = Crc32::new();
  let mut seen_bytes = false;
  for chunk in chunks {
    if chunk.is_empty() {
      continue;
    }
    if inject_reset_mutant && seen_bytes {
      // Test-only mutant: resets the running CRC-32 register at a non-empty chunk boundary.
      incremental = Crc32::new();
    }
    incremental = incremental.update(chunk);
    seen_bytes = true;
  }

  let observed = incremental.value();
  if observed != single {
    return Err(format!(
      "crc32_chunk_split_mismatch: single={single:#010x}, observed={observed:#010x}, chunks={}",
      chunks.len()
    ));
  }
  Ok(())
}

#[test]
fn negative_control_crc32_chunk_split_mutant_shrinks_to_minimal_two_chunks() {
  let temp_dir = TempDirGuard::create("crc32-neg");
  let persist_path = temp_dir.child("crc32_split_mutant.pbt");

  let config = PropertyConfig::new("crc32_split_mutant", 0x1377_E001_0000_0001)
    .with_cases(64)
    .with_steps_per_case(24)
    .with_persist_path(&persist_path);
  let runner = SequenceRunner::new(config);

  let outcome = runner
    .run_and_persist(
      |rng, steps| gen_raw_byte_chunks(rng, steps, 6),
      |chunks| check_crc32_split_invariance(chunks, true),
    )
    .expect_err("CRC-32 chunk-split reset mutant must fail");

  let minimal = outcome.record().sequence();
  assert_eq!(outcome.record().original_len(), 24);
  assert_eq!(minimal, &[vec![0x00_u8], vec![0x00_u8]], "expected exact minimal 2x1-byte chunking");
  let expected_single = Crc32::new().update(&[0x00, 0x00]).value();
  let expected_mutant = Crc32::new().update(&[0x00]).value();
  let expected_failure =
    format!("crc32_chunk_split_mismatch: single={expected_single:#010x}, observed={expected_mutant:#010x}, chunks=2");
  assert_eq!(outcome.record().failure(), expected_failure);
  assert_one_minimal(minimal, |chunks| check_crc32_split_invariance(chunks, true));

  let replay_red =
    SequenceRunner::replay_file::<Vec<u8>, _>(&persist_path, |chunks| check_crc32_split_invariance(chunks, true));
  assert_eq!(
    replay_red,
    Err(ReplayError::Reproduced {
      property: "crc32_split_mutant".to_owned(),
      seed: outcome.record().seed(),
      minimal_len: 2,
      recorded_failure: expected_failure.clone(),
      actual_failure: expected_failure,
    })
  );

  let green: FailureRecord<Vec<u8>> =
    SequenceRunner::replay_file(&persist_path, |chunks| check_crc32_split_invariance(chunks, false))
      .expect("real Crc32::update must pass replayed minimal chunking");
  assert_eq!(green.sequence(), &[vec![0x00_u8], vec![0x00_u8]]);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GzipHeaderOutcome {
  Decision(GzipHeaderDecision),
  Truncated,
}

fn evaluate_gzip_header_bytes(bytes: &[u8]) -> GzipHeaderOutcome {
  let Some(&id1) = bytes.first() else {
    return GzipHeaderOutcome::Truncated;
  };
  if !GzipHeaderDecision::first_magic_matches(id1) {
    return GzipHeaderOutcome::Decision(GzipHeaderDecision::NotGzip);
  }
  let Some(&id2) = bytes.get(1) else {
    return GzipHeaderOutcome::Truncated;
  };
  if !GzipHeaderDecision::second_magic_matches(id2) {
    return GzipHeaderOutcome::Decision(GzipHeaderDecision::NotGzip);
  }
  let Some(&method) = bytes.get(2) else {
    return GzipHeaderOutcome::Truncated;
  };
  GzipHeaderOutcome::Decision(GzipHeaderDecision::decide(id1, id2, method))
}

fn check_gzip_header_split_invariance(chunks: &[Vec<u8>], inject_drop_buffer_mutant: bool) -> Result<(), String> {
  let joined = join_chunks(chunks);
  let single = evaluate_gzip_header_bytes(&joined);

  let observed = if inject_drop_buffer_mutant {
    // Test-only mutant: inspects each chunk independently without buffering partial
    // header bytes across chunk boundaries.
    let mut last = GzipHeaderOutcome::Truncated;
    for chunk in chunks {
      if chunk.is_empty() {
        continue;
      }
      last = evaluate_gzip_header_bytes(chunk);
      if matches!(last, GzipHeaderOutcome::Decision(_)) {
        break;
      }
    }
    last
  } else {
    let mut buffered = Vec::new();
    let mut resolved = GzipHeaderOutcome::Truncated;
    for chunk in chunks {
      buffered.extend_from_slice(chunk);
      resolved = evaluate_gzip_header_bytes(&buffered);
      if matches!(resolved, GzipHeaderOutcome::Decision(_)) {
        break;
      }
    }
    resolved
  };

  if observed != single {
    return Err(format!(
      "gzip_header_chunk_split_mismatch: single={single:?}, observed={observed:?}, chunks={}",
      chunks.len()
    ));
  }
  Ok(())
}

#[test]
fn negative_control_gzip_header_split_mutant_shrinks_to_minimal_two_chunks() {
  const GZIP_ALPHABET: &[u8] = &[0x1F, 0x8B, 0x08, 0x00, 0x07];
  let temp_dir = TempDirGuard::create("gzip-header-neg");
  let persist_path = temp_dir.child("gzip_header_split_mutant.pbt");

  let config = PropertyConfig::new("gzip_header_split_mutant", 0x1377_E002_0000_0001)
    .with_cases(64)
    .with_steps_per_case(16)
    .with_persist_path(&persist_path);
  let runner = SequenceRunner::new(config);

  let outcome = runner
    .run_and_persist(
      |rng, steps| gen_alphabet_chunks(rng, steps, GZIP_ALPHABET, 3),
      |chunks| check_gzip_header_split_invariance(chunks, true),
    )
    .expect_err("gzip header chunk-split mutant must fail");

  let minimal = outcome.record().sequence();
  let total_bytes: usize = minimal.iter().map(Vec::len).sum();
  assert_eq!(outcome.record().original_len(), 16);
  assert_eq!(minimal, &[vec![0x1F_u8], vec![0x8B_u8]], "expected exact minimal 2-byte magic split: {minimal:?}");
  assert_eq!(total_bytes, 2);
  let expected_failure = "gzip_header_chunk_split_mismatch: single=Truncated, observed=Decision(NotGzip), chunks=2";
  assert_eq!(outcome.record().failure(), expected_failure);
  assert_one_minimal(minimal, |chunks| check_gzip_header_split_invariance(chunks, true));

  let replay_red =
    SequenceRunner::replay_file::<Vec<u8>, _>(&persist_path, |chunks| check_gzip_header_split_invariance(chunks, true));
  assert_eq!(
    replay_red,
    Err(ReplayError::Reproduced {
      property: "gzip_header_split_mutant".to_owned(),
      seed: outcome.record().seed(),
      minimal_len: 2,
      recorded_failure: expected_failure.to_owned(),
      actual_failure: expected_failure.to_owned(),
    })
  );

  let green: FailureRecord<Vec<u8>> =
    SequenceRunner::replay_file(&persist_path, |chunks| check_gzip_header_split_invariance(chunks, false))
      .expect("buffered GzipHeaderDecision must pass replayed minimal chunking");
  assert_eq!(green.sequence().len(), 2);
}

fn run_delimiter_stage_vec(chunks: &[Vec<u8>], delimiter: &[u8]) -> Result<Vec<Vec<u8>>, String> {
  let stage = Framing::delimiter(bs(delimiter), 64, true).expect("a delimiter");
  LinearStreamProbe::<ByteString, ByteString>::from_elements(chunks_to_byte_strings(chunks), vec![stage])
    .run_to_seq()
    .map(|frames| frames.into_iter().map(|frame| frame.to_vec()).collect())
    .map_err(|err| err.to_string())
}

fn check_delimiter_split_invariance(chunks: &[Vec<u8>], inject_per_chunk_mutant: bool) -> Result<(), String> {
  const DELIMITER: &[u8] = &[0xFF, 0x00];
  let joined = join_chunks(chunks);
  let single = run_delimiter_stage_vec(&[joined], DELIMITER)?;

  let observed = if inject_per_chunk_mutant {
    // Test-only mutant: runs delimiter framing on each non-empty chunk independently,
    // dropping partial delimiter matches across chunk boundaries.
    let mut frames = Vec::new();
    for chunk in chunks {
      if chunk.is_empty() {
        continue;
      }
      frames.extend(run_delimiter_stage_vec(slice::from_ref(chunk), DELIMITER)?);
    }
    frames
  } else {
    run_delimiter_stage_vec(chunks, DELIMITER)?
  };

  if observed != single {
    return Err(format!(
      "delimiter_chunk_split_mismatch: single_frames={}, observed_frames={}, chunks={}",
      single.len(),
      observed.len(),
      chunks.len()
    ));
  }
  Ok(())
}

#[test]
fn negative_control_delimiter_framing_split_mutant_shrinks_to_minimal_two_chunks() {
  const DELIM_ALPHABET: &[u8] = &[0x00, 0x01, 0x7F, 0xFF];
  let temp_dir = TempDirGuard::create("delim-neg");
  let persist_path = temp_dir.child("delimiter_split_mutant.pbt");

  let config = PropertyConfig::new("delimiter_split_mutant", 0x1377_E003_0000_0001)
    .with_cases(64)
    .with_steps_per_case(20)
    .with_persist_path(&persist_path);
  let runner = SequenceRunner::new(config);

  let outcome = runner
    .run_and_persist(
      |rng, steps| gen_alphabet_chunks(rng, steps, DELIM_ALPHABET, 4),
      |chunks| check_delimiter_split_invariance(chunks, true),
    )
    .expect_err("delimiter chunk-split mutant must fail");

  let minimal = outcome.record().sequence();
  assert_eq!(outcome.record().original_len(), 20);
  assert_eq!(minimal, &[vec![0x00_u8], vec![0x00_u8]], "expected minimal 2-chunk unmerged frame mismatch");
  let expected_failure = "delimiter_chunk_split_mismatch: single_frames=1, observed_frames=2, chunks=2";
  assert_eq!(outcome.record().failure(), expected_failure);
  assert_one_minimal(minimal, |chunks| check_delimiter_split_invariance(chunks, true));

  let replay_red =
    SequenceRunner::replay_file::<Vec<u8>, _>(&persist_path, |chunks| check_delimiter_split_invariance(chunks, true));
  assert_eq!(
    replay_red,
    Err(ReplayError::Reproduced {
      property: "delimiter_split_mutant".to_owned(),
      seed: outcome.record().seed(),
      minimal_len: 2,
      recorded_failure: expected_failure.to_owned(),
      actual_failure: expected_failure.to_owned(),
    })
  );

  let green: FailureRecord<Vec<u8>> =
    SequenceRunner::replay_file(&persist_path, |chunks| check_delimiter_split_invariance(chunks, false))
      .expect("real Framing::delimiter must pass replayed minimal chunking");
  assert_eq!(green.sequence(), &[vec![0x00_u8], vec![0x00_u8]]);
}
