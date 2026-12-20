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

//! Parse-boundary property tests and off-by-one negative controls for `ActorSystemName` (#1376).

use alloc::{borrow::ToOwned, format, string::String};
use core::slice;
use std::{
  env, fs,
  path::PathBuf,
  process,
  sync::atomic::{AtomicU64, Ordering},
};

use fraktor_testkit_pbt::{
  boundary::actor_system_name::{ActorSystemNameGenerator, ActorSystemNameInput},
  corpus::FailureRecord,
  rng::SplitMix64,
  runner::{PropertyConfig, ReplayError, SequenceRunner},
};

use super::{ActorSystem, InvalidActorSystemNameException};
use crate::kernel::{sync::Arc, tests::ChannelBoundary};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_record_path(label: &str) -> PathBuf {
  let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
  env::temp_dir().join(format!("fraktor-sysname-pbt-{label}-{}-{seq}.pbt", process::id()))
}

/// Independent reference oracle for `ledger/domain-primitives/actor-system-name.json`
/// and `ActorSystemName.Spec.isValidSystemName`.
fn reference_is_valid_system_name(name: &str) -> bool {
  let mut chars = name.chars();
  let Some(first) = chars.next() else {
    return false;
  };
  if !first.is_ascii_alphanumeric() {
    return false;
  }
  chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '-' || ch == '_')
}

fn check_system_name_batch<F>(inputs: &[ActorSystemNameInput], mut validator: F) -> Result<(), String>
where
  F: FnMut(&str) -> Result<(), String>,
{
  for (index, input) in inputs.iter().enumerate() {
    let name = input.as_str();
    let expected = reference_is_valid_system_name(name);
    let outcome = validator(name);
    let actual = outcome.is_ok();
    if actual != expected {
      return Err(format!(
        "system name mismatch at index {index} for {name:?}: expected accepted={expected}, got accepted={actual}"
      ));
    }
    if let Err(rejected_name) = outcome {
      if rejected_name != name {
        return Err(format!("error payload mismatch for {name:?}: got {rejected_name:?}"));
      }
    }
  }
  Ok(())
}

fn real_system_name_check(name: &str) -> Result<(), String> {
  InvalidActorSystemNameException::check(name).map_err(|err| err.name().to_owned())
}

/// Test-only copy of `InvalidActorSystemNameException::check` with an off-by-one upper
/// bound on lowercase ASCII letters (`b'a'..=b'y'` instead of `b'a'..=b'z'`).
fn test_copy_check_excluding_z(name: &str) -> Result<(), String> {
  let is_alnum_buggy = |byte: u8| (b'a'..=b'y').contains(&byte) || byte.is_ascii_uppercase() || byte.is_ascii_digit();
  let bytes = name.as_bytes();
  let valid = !bytes.is_empty()
    && is_alnum_buggy(bytes[0])
    && bytes[1..].iter().all(|&b| is_alnum_buggy(b) || b == b'-' || b == b'_');
  if valid {
    Ok(())
  } else {
    Err(name.to_owned())
  }
}

#[test]
fn actor_system_name_parse_boundary_property() {
  let corpus = ActorSystemNameGenerator::boundary_corpus();
  if let Err(err) = check_system_name_batch(&corpus, real_system_name_check) {
    panic!("boundary corpus failed: {err}");
  }

  let config = PropertyConfig::new("actor_system_name_parse_boundary", 0x1376_0200)
    .with_cases(64)
    .with_steps_per_case(128)
    .with_env_overrides();
  let runner = SequenceRunner::new(config);
  if let Err(outcome) = runner.run_and_persist(ActorSystemNameGenerator::generate_batch, |inputs| {
    check_system_name_batch(inputs, real_system_name_check)
  }) {
    panic!("{outcome}");
  }

  for sample in ["", "-", "_", "a", "z", "0", "9", "A", "Z", "a-", "a_", "a b", "é"] {
    let expected = reference_is_valid_system_name(sample);
    let result = ActorSystem::try_new(sample, Arc::new(ChannelBoundary::new()));
    assert_eq!(result.is_ok(), expected, "ActorSystem::try_new({sample:?}) disagreed with catalogued constraint");
    if let Err(err) = result {
      assert_eq!(err.name(), sample);
    }
  }
}

#[test]
fn actor_system_name_persisted_boundary_sequence_replays_deterministically() {
  let path = temp_record_path("replay");
  let mut rng = SplitMix64::new(0x1376_0201);
  let sample = ActorSystemNameGenerator::generate_batch(&mut rng, 48);
  let record = FailureRecord::new("actor_system_name_parse_boundary", 0x1376_0201, 48, "sample replay", sample.clone());
  record.write_to_path(&path).expect("write record");

  let loaded = SequenceRunner::replay_file::<ActorSystemNameInput, _>(&path, |inputs| {
    check_system_name_batch(inputs, real_system_name_check)
  });
  drop(fs::remove_file(&path));

  let loaded = loaded.expect("persisted ActorSystemName boundary sequence must replay green");
  assert_eq!(loaded.sequence(), sample.as_slice());
}

#[test]
fn actor_system_name_off_by_one_alnum_bound_negative_control() {
  let path = temp_record_path("neg-z");
  let config = PropertyConfig::new("actor_system_name_off_by_one_z", 0x1376_0202)
    .with_cases(64)
    .with_steps_per_case(64)
    .with_persist_path(&path);
  let runner = SequenceRunner::new(config);

  let outcome = runner
    .run_and_persist(ActorSystemNameGenerator::generate_batch, |inputs| {
      check_system_name_batch(inputs, test_copy_check_excluding_z)
    })
    .expect_err("off-by-one lowercase bound (< 'z') must fail");

  let expected_counterexample = ActorSystemNameInput::new("z");
  assert_eq!(outcome.record().sequence(), slice::from_ref(&expected_counterexample));
  assert!(
    outcome.record().failure().contains(r#"for "z": expected accepted=true, got accepted=false"#),
    "unexpected failure message: {}",
    outcome.record().failure()
  );

  let replay_red = SequenceRunner::replay_file::<ActorSystemNameInput, _>(&path, |inputs| {
    check_system_name_batch(inputs, test_copy_check_excluding_z)
  });
  match replay_red {
    | Err(ReplayError::Reproduced { minimal_len, actual_failure, recorded_failure, .. }) => {
      assert_eq!(minimal_len, 1);
      assert_eq!(actual_failure, recorded_failure);
      assert!(actual_failure.contains(r#"for "z": expected accepted=true, got accepted=false"#));
    },
    | other => panic!("expected ReplayError::Reproduced, got {other:?}"),
  }

  let replay_green = SequenceRunner::replay_file::<ActorSystemNameInput, _>(&path, |inputs| {
    check_system_name_batch(inputs, real_system_name_check)
  })
  .expect("real InvalidActorSystemNameException::check must pass replayed minimal counterexample");
  drop(fs::remove_file(&path));
  assert_eq!(replay_green.sequence(), &[expected_counterexample]);
}
