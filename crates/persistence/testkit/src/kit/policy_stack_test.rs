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
use crate::kit::{ProcessingResult, TestKitError};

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
