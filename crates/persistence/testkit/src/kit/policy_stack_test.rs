// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A policy runs after the lock of its slot is released.

use std::sync::{Arc, Weak};

use super::PolicySlot;
use crate::kit::{ProcessingPolicy, ProcessingResult, TestKitError};

#[test]
fn a_condition_may_use_its_own_slot() {
  let slot = Arc::new(PolicySlot::<u8>::new());
  let own: Weak<PolicySlot<u8>> = Arc::downgrade(&slot);
  slot.push_counted_cond(2, ProcessingResult::StorageFailure(TestKitError::ExpectedFailure), move |_, _| {
    own.upgrade().expect("slot").reset();
    true
  });

  assert!(matches!(slot.evaluate("pid", &0), ProcessingResult::StorageFailure(_)));
  assert!(matches!(slot.evaluate("pid", &0), ProcessingResult::Success));
}

/// Restoring sets the slot without a look at what it holds (`TestOps.scala:44-48,114-117`,
/// `TestKitStorage.scala:185-190`).
#[test]
fn a_used_up_count_replaces_a_policy_that_was_set_meanwhile() {
  struct RejectAll;
  impl ProcessingPolicy<u8> for RejectAll {
    fn try_process(&self, _persistence_id: &str, _operation: &u8) -> ProcessingResult {
      ProcessingResult::Reject(TestKitError::ExpectedRejection)
    }
  }
  let slot = Arc::new(PolicySlot::<u8>::new());
  let own = Arc::downgrade(&slot);
  slot.push_counted_cond(1, ProcessingResult::StorageFailure(TestKitError::ExpectedFailure), move |_, _| {
    own.upgrade().expect("slot").set_custom(Arc::new(RejectAll));
    true
  });

  assert!(matches!(slot.evaluate("pid", &0), ProcessingResult::StorageFailure(_)));
  assert!(matches!(slot.evaluate("pid", &0), ProcessingResult::Success));
}
