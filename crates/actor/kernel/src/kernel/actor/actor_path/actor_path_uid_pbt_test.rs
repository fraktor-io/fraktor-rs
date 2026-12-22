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

//! Parse-boundary property tests and off-by-one negative controls for `ActorPathUid` (#1376).

use alloc::{format, string::String};
use core::{slice, str};
use std::{
  env, fs,
  path::PathBuf,
  process,
  sync::atomic::{AtomicU64, Ordering},
};

use fraktor_actor_kernel_domain::actor::ActorPathUid;
use fraktor_testkit_pbt::{
  boundary::actor_path_uid::{ActorPathUidGenerator, ActorPathUidInput},
  corpus::FailureRecord,
  rng::SplitMix64,
  runner::{PropertyConfig, ReplayError, SequenceRunner},
};

const BMP_ND_ZEROS: [u32; 37] = [
  0x0030, 0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6, 0x0C66, 0x0CE6, 0x0D66, 0x0DE6,
  0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80, 0x1A90, 0x1B50, 0x1BB0, 0x1C40,
  0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0, 0xFF10,
];

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_record_path(label: &str) -> PathBuf {
  let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
  env::temp_dir().join(format!("fraktor-uid-pbt-{label}-{}-{seq}.pbt", process::id()))
}

fn oracle_bmp_digit(ch: char) -> Option<u8> {
  let cp = ch as u32;
  BMP_ND_ZEROS.iter().find_map(|&base| (base..=base + 9).contains(&cp).then(|| (cp - base) as u8))
}

/// Independent reference oracle for `ledger/domain-primitives/actor-path-uid.json`
/// and `ActorPathUid.Spec.parseUidBytes`.
fn reference_parse_uid(bytes: &[u8]) -> Option<i32> {
  let text = str::from_utf8(bytes).ok()?;
  let (negative, rest) = if let Some(stripped) = text.strip_prefix('-') {
    (true, stripped)
  } else if let Some(stripped) = text.strip_prefix('+') {
    (false, stripped)
  } else {
    (false, text)
  };
  if rest.is_empty() {
    return None;
  }
  let limit: i128 = if negative { 2_147_483_648 } else { 2_147_483_647 };
  let mut acc: i128 = 0;
  for ch in rest.chars() {
    let digit = oracle_bmp_digit(ch)?;
    acc = acc * 10 + i128::from(digit);
    if acc > limit {
      return None;
    }
  }
  let signed = if negative { -acc } else { acc };
  i32::try_from(signed).ok()
}

fn check_uid_batch<F>(inputs: &[ActorPathUidInput], mut parser: F) -> Result<(), String>
where
  F: FnMut(&[u8]) -> Option<ActorPathUid>,
{
  for (index, input) in inputs.iter().enumerate() {
    let expected = reference_parse_uid(input.as_bytes());
    let actual = parser(input.as_bytes());
    let actual_val = actual.map(ActorPathUid::get);
    if actual_val != expected {
      return Err(format!(
        "uid parse mismatch at index {index} for bytes {:?} ({:?}): expected {:?}, got {:?}",
        input.as_bytes(),
        input.as_str(),
        expected,
        actual_val
      ));
    }
    if let Some(uid) = actual {
      if uid.is_defined() != (uid.get() != 0) {
        return Err(format!("is_defined mismatch for uid {}", uid.get()));
      }
    }
    if let Some(text) = input.as_str() {
      let via_str = ActorPathUid::parse(text).map(ActorPathUid::get);
      if parser(input.as_bytes()).map(ActorPathUid::get) == expected && via_str != expected {
        return Err(format!("ActorPathUid::parse({text:?}) disagreed with parse_bytes: got {via_str:?}"));
      }
    }
  }
  Ok(())
}

/// Test-only copy of `ActorPathUid::parse_bytes` with parameterized positive and negative
/// magnitude limits so off-by-one boundary defects can be injected without touching production code.
fn test_copy_parse_bytes_with_limits(bytes: &[u8], pos_limit: i64, neg_limit: i64) -> Option<ActorPathUid> {
  let text = str::from_utf8(bytes).ok()?;
  let (negative, rest) = if let Some(stripped) = text.strip_prefix('-') {
    (true, stripped)
  } else if let Some(stripped) = text.strip_prefix('+') {
    (false, stripped)
  } else {
    (false, text)
  };
  if rest.is_empty() {
    return None;
  }
  let limit = if negative { neg_limit } else { pos_limit };
  let mut acc: i64 = 0;
  for ch in rest.chars() {
    let digit = oracle_bmp_digit(ch)?;
    let next = acc * 10 + i64::from(digit);
    if next > limit {
      return None;
    }
    acc = next;
  }
  let signed = if negative { -acc } else { acc };
  Some(ActorPathUid::new(signed as i32))
}

#[test]
fn actor_path_uid_parse_boundary_property() {
  let corpus = ActorPathUidGenerator::boundary_corpus();
  if let Err(err) = check_uid_batch(&corpus, ActorPathUid::parse_bytes) {
    panic!("boundary corpus failed: {err}");
  }

  let config = PropertyConfig::new("actor_path_uid_parse_boundary", 0x1376_0100)
    .with_cases(64)
    .with_steps_per_case(128)
    .with_env_overrides();
  let runner = SequenceRunner::new(config);
  if let Err(outcome) = runner
    .run_and_persist(ActorPathUidGenerator::generate_batch, |inputs| check_uid_batch(inputs, ActorPathUid::parse_bytes))
  {
    panic!("{outcome}");
  }
}

#[test]
fn actor_path_uid_persisted_boundary_sequence_replays_deterministically() {
  let path = temp_record_path("replay");
  let mut rng = SplitMix64::new(0x1376_0101);
  let sample = ActorPathUidGenerator::generate_batch(&mut rng, 48);
  let record = FailureRecord::new("actor_path_uid_parse_boundary", 0x1376_0101, 48, "sample replay", sample.clone());
  record.write_to_path(&path).expect("write record");

  let loaded = SequenceRunner::replay_file::<ActorPathUidInput, _>(&path, |inputs| {
    check_uid_batch(inputs, ActorPathUid::parse_bytes)
  });
  drop(fs::remove_file(&path));

  let loaded = loaded.expect("persisted ActorPathUid boundary sequence must replay green");
  assert_eq!(loaded.sequence(), sample.as_slice());
}

#[test]
fn actor_path_uid_off_by_one_upper_bound_negative_control() {
  let path = temp_record_path("neg-upper");
  let config = PropertyConfig::new("actor_path_uid_off_by_one_upper", 0x1376_0102)
    .with_cases(64)
    .with_steps_per_case(64)
    .with_persist_path(&path);
  let runner = SequenceRunner::new(config);

  let buggy_parse = |bytes: &[u8]| test_copy_parse_bytes_with_limits(bytes, 2_147_483_646, 2_147_483_648);
  let outcome = runner
    .run_and_persist(ActorPathUidGenerator::generate_batch, |inputs| check_uid_batch(inputs, buggy_parse))
    .expect_err("off-by-one upper bound (2147483646) must fail");

  let expected_counterexample = ActorPathUidInput::from_text("2147483647");
  assert_eq!(outcome.record().sequence(), slice::from_ref(&expected_counterexample));
  assert!(
    outcome.record().failure().contains("expected Some(2147483647), got None"),
    "unexpected failure message: {}",
    outcome.record().failure()
  );

  let replay_red =
    SequenceRunner::replay_file::<ActorPathUidInput, _>(&path, |inputs| check_uid_batch(inputs, buggy_parse));
  match replay_red {
    | Err(ReplayError::Reproduced { minimal_len, actual_failure, recorded_failure, .. }) => {
      assert_eq!(minimal_len, 1);
      assert_eq!(actual_failure, recorded_failure);
      assert!(actual_failure.contains("expected Some(2147483647), got None"));
    },
    | other => panic!("expected ReplayError::Reproduced, got {other:?}"),
  }

  let replay_green = SequenceRunner::replay_file::<ActorPathUidInput, _>(&path, |inputs| {
    check_uid_batch(inputs, ActorPathUid::parse_bytes)
  })
  .expect("real ActorPathUid::parse_bytes must pass replayed minimal counterexample");
  drop(fs::remove_file(&path));
  assert_eq!(replay_green.sequence(), &[expected_counterexample]);
}

#[test]
fn actor_path_uid_off_by_one_lower_bound_negative_control() {
  let path = temp_record_path("neg-lower");
  let config = PropertyConfig::new("actor_path_uid_off_by_one_lower", 0x1376_0103)
    .with_cases(64)
    .with_steps_per_case(64)
    .with_persist_path(&path);
  let runner = SequenceRunner::new(config);

  let buggy_parse = |bytes: &[u8]| test_copy_parse_bytes_with_limits(bytes, 2_147_483_647, 2_147_483_647);
  let outcome = runner
    .run_and_persist(ActorPathUidGenerator::generate_batch, |inputs| check_uid_batch(inputs, buggy_parse))
    .expect_err("off-by-one negative bound (2147483647 instead of 2147483648) must fail");

  let expected_counterexample = ActorPathUidInput::from_text("-2147483648");
  assert_eq!(outcome.record().sequence(), slice::from_ref(&expected_counterexample));
  assert!(
    outcome.record().failure().contains("expected Some(-2147483648), got None"),
    "unexpected failure message: {}",
    outcome.record().failure()
  );

  let replay_red =
    SequenceRunner::replay_file::<ActorPathUidInput, _>(&path, |inputs| check_uid_batch(inputs, buggy_parse));
  assert!(matches!(replay_red, Err(ReplayError::Reproduced { minimal_len: 1, .. })));

  let replay_green = SequenceRunner::replay_file::<ActorPathUidInput, _>(&path, |inputs| {
    check_uid_batch(inputs, ActorPathUid::parse_bytes)
  })
  .expect("real ActorPathUid::parse_bytes must pass replayed minimal counterexample");
  drop(fs::remove_file(&path));
  assert_eq!(replay_green.sequence(), &[expected_counterexample]);
}
