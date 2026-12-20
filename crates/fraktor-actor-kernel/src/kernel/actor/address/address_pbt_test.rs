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

//! Parse-boundary property tests and off-by-one negative controls for `Address` (#1376).

use alloc::{format, string::String};
use core::slice;
use std::{
  env, fs,
  path::PathBuf,
  process,
  sync::atomic::{AtomicU64, Ordering},
};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_testkit_pbt::{
  boundary::address::{AddressAuthorityGenerator, AddressAuthorityInput},
  corpus::FailureRecord,
  rng::SplitMix64,
  runner::{PropertyConfig, ReplayError, SequenceRunner},
};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_record_path(label: &str) -> PathBuf {
  let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
  env::temp_dir().join(format!("fraktor-address-pbt-{label}-{}-{seq}.pbt", process::id()))
}

/// Independent reference oracle for `ledger/domain-primitives/address.json`
/// and `Address.Spec.isValidAuthorityAddress`.
fn reference_is_valid_authority_address(input: &AddressAuthorityInput) -> bool {
  match (input.user_info(), input.port()) {
    | (None, None) => true,
    | (Some(_), Some(_)) => !input.host().rsplit('.').next().is_some_and(|final_label| final_label.contains('_')),
    | _ => false,
  }
}

fn check_address_batch<F>(inputs: &[AddressAuthorityInput], mut check_one: F) -> Result<(), String>
where
  F: FnMut(&AddressAuthorityInput) -> bool,
{
  for (index, input) in inputs.iter().enumerate() {
    let expected = reference_is_valid_authority_address(input);
    let actual = check_one(input);
    if actual != expected {
      return Err(format!(
        "address authority mismatch at index {index} for {input:?}: expected accepted={expected}, got accepted={actual}"
      ));
    }
  }
  Ok(())
}

fn real_address_accepts(input: &AddressAuthorityInput) -> bool {
  let Some(addr) = Address::from_authority(input.protocol(), input.host(), input.user_info(), input.port()) else {
    return false;
  };
  let valid = !addr.has_invalid_host_characters();
  if valid {
    addr.check_host_characters();
  }
  match (input.user_info(), input.port()) {
    | (None, None) => {
      assert!(addr.has_local_scope() && !addr.has_global_scope());
      assert_eq!(addr.protocol(), input.protocol());
      assert_eq!(addr.system(), input.host());
      assert_eq!(addr.host(), None);
      assert_eq!(addr.port(), None);
    },
    | (Some(user), Some(port)) => {
      assert!(!addr.has_local_scope() && addr.has_global_scope());
      assert_eq!(addr.protocol(), input.protocol());
      assert_eq!(addr.system(), user);
      assert_eq!(addr.host(), Some(input.host()));
      assert_eq!(addr.port(), Some(port));
    },
    | _ => panic!("from_authority must reject mismatched user_info and port"),
  }
  valid
}

/// Test-only copy of `Address` authority acceptance with an off-by-one loop bound
/// in `invalid_host_suffix` (`while end > 1` instead of `while end != 0`, skipping byte 0).
fn test_copy_address_accepts_skipping_index_zero(input: &AddressAuthorityInput) -> bool {
  let Some(addr) = Address::from_authority(input.protocol(), input.host(), input.user_info(), input.port()) else {
    return false;
  };
  let Some(host) = addr.host() else {
    return true;
  };
  let bytes = host.as_bytes();
  let mut end = bytes.len();
  while end > 1 {
    end -= 1;
    match bytes[end] {
      | b'.' => return true,
      | b'_' => return false,
      | _ => {},
    }
  }
  true
}

#[test]
fn address_parse_boundary_property() {
  let corpus = AddressAuthorityGenerator::boundary_corpus();
  if let Err(err) = check_address_batch(&corpus, real_address_accepts) {
    panic!("boundary corpus failed: {err}");
  }

  let config = PropertyConfig::new("address_parse_boundary", 0x1376_0300)
    .with_cases(64)
    .with_steps_per_case(128)
    .with_env_overrides();
  let runner = SequenceRunner::new(config);
  if let Err(outcome) = runner.run_and_persist(AddressAuthorityGenerator::generate_batch, |inputs| {
    check_address_batch(inputs, real_address_accepts)
  }) {
    panic!("{outcome}");
  }
}

#[test]
fn address_persisted_boundary_sequence_replays_deterministically() {
  let path = temp_record_path("replay");
  let mut rng = SplitMix64::new(0x1376_0301);
  let sample = AddressAuthorityGenerator::generate_batch(&mut rng, 48);
  let record = FailureRecord::new("address_parse_boundary", 0x1376_0301, 48, "sample replay", sample.clone());
  record.write_to_path(&path).expect("write record");

  let loaded = SequenceRunner::replay_file::<AddressAuthorityInput, _>(&path, |inputs| {
    check_address_batch(inputs, real_address_accepts)
  });
  drop(fs::remove_file(&path));

  let loaded = loaded.expect("persisted Address boundary sequence must replay green");
  assert_eq!(loaded.sequence(), sample.as_slice());
}

#[test]
fn address_off_by_one_host_suffix_negative_control() {
  let path = temp_record_path("neg-host-suffix");
  let config = PropertyConfig::new("address_off_by_one_host_suffix", 0x1376_0302)
    .with_cases(64)
    .with_steps_per_case(64)
    .with_persist_path(&path);
  let runner = SequenceRunner::new(config);

  let outcome = runner
    .run_and_persist(AddressAuthorityGenerator::generate_batch, |inputs| {
      check_address_batch(inputs, test_copy_address_accepts_skipping_index_zero)
    })
    .expect_err("off-by-one host suffix loop (skipping index 0) must fail");

  let expected_counterexample = AddressAuthorityInput::new("", "_", Some(String::new()), Some(0));
  assert_eq!(outcome.record().sequence(), slice::from_ref(&expected_counterexample));
  assert!(
    outcome.record().failure().contains("expected accepted=false, got accepted=true"),
    "unexpected failure message: {}",
    outcome.record().failure()
  );

  let replay_red = SequenceRunner::replay_file::<AddressAuthorityInput, _>(&path, |inputs| {
    check_address_batch(inputs, test_copy_address_accepts_skipping_index_zero)
  });
  match replay_red {
    | Err(ReplayError::Reproduced { minimal_len, actual_failure, recorded_failure, .. }) => {
      assert_eq!(minimal_len, 1);
      assert_eq!(actual_failure, recorded_failure);
      assert!(actual_failure.contains("expected accepted=false, got accepted=true"));
    },
    | other => panic!("expected ReplayError::Reproduced, got {other:?}"),
  }

  let replay_green = SequenceRunner::replay_file::<AddressAuthorityInput, _>(&path, |inputs| {
    check_address_batch(inputs, real_address_accepts)
  })
  .expect("real Address validation must pass replayed minimal counterexample");
  drop(fs::remove_file(&path));
  assert_eq!(replay_green.sequence(), &[expected_counterexample]);
}
