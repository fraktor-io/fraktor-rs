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

//! The count of admitted senders, and the seal that turns senders away.

use portable_atomic::Ordering;

use super::{SenderAdmissions, ONE_SENDER, SEALED};

impl SenderAdmissions {
  /// Returns how many admitted senders have not retired, for a replay that
  /// compares the count with its model (`mailbox_send_admission_mbt_test.rs`).
  pub(crate) fn announced(&self) -> usize {
    self.0.load(Ordering::Acquire) / ONE_SENDER
  }

  /// Returns whether the admissions are sealed.
  pub(crate) fn is_sealed(&self) -> bool {
    self.0.load(Ordering::Acquire) & SEALED != 0
  }
}

#[test]
fn a_close_waits_only_for_the_senders_admitted_before_the_seal() {
  let admissions = SenderAdmissions::new();
  assert!(admissions.all_retired());
  assert!(admissions.try_admit());
  assert!(admissions.try_admit());
  assert_eq!(admissions.announced(), 2);
  admissions.seal();
  assert!(!admissions.all_retired(), "a close waits for a sender admitted before the seal");
  admissions.retire();
  admissions.retire();
  assert!(admissions.all_retired());
  admissions.await_retired();
}

// A sender after the seal is turned away without touching the count, so no
// number of them can hold a close back (#2325, review of PR #2366).
#[test]
fn a_sender_after_the_seal_is_turned_away_without_being_counted() {
  let admissions = SenderAdmissions::new();
  assert!(admissions.try_admit());
  admissions.seal();
  for _ in 0..1_000 {
    assert!(!admissions.try_admit(), "a sealed word admits nobody");
    let mut enqueued = false;
    assert_eq!(
      admissions.admit(7_u32, |value| {
        enqueued = true;
        value
      }),
      Err(7)
    );
    assert!(!enqueued, "a refused sender never enqueues");
  }
  assert_eq!(admissions.announced(), 1, "only the sender admitted before the seal is counted");
  assert!(admissions.is_sealed());
  admissions.retire();
  assert!(admissions.all_retired());
}
