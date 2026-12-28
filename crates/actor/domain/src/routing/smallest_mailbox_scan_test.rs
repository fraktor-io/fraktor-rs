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

use super::SmallestMailboxScan;
use crate::routing::{MailboxDepth, RouteeMailboxLoad, SmallestMailboxChoice};

const IDLE: RouteeMailboxLoad = RouteeMailboxLoad::Open { processing: false, depth: MailboxDepth::Empty };
const BUSY: RouteeMailboxLoad = RouteeMailboxLoad::Open { processing: true, depth: MailboxDepth::Empty };

fn counted(count: i64) -> RouteeMailboxLoad {
  RouteeMailboxLoad::Open { processing: false, depth: MailboxDepth::Counted(count) }
}

#[test]
fn a_new_scan_has_no_proposal() {
  assert_eq!(SmallestMailboxScan::new().proposal(), None);
}

#[test]
fn a_routee_with_score_zero_wins_at_once() {
  let mut scan = SmallestMailboxScan::new();
  assert!(!scan.offer(0, BUSY));
  assert!(scan.offer(1, IDLE));
  assert_eq!(scan.proposal(), Some(1));
}

#[test]
fn a_closed_routee_wins_at_once() {
  let mut scan = SmallestMailboxScan::new();
  assert!(scan.offer(0, RouteeMailboxLoad::Closed));
  assert_eq!(scan.proposal(), Some(0));
}

#[test]
fn only_a_strictly_lower_score_replaces_the_proposal() {
  let mut scan = SmallestMailboxScan::new();
  assert!(!scan.offer(0, counted(3)));
  assert!(!scan.offer(1, counted(3)));
  assert_eq!(scan.proposal(), Some(0));
  assert!(!scan.offer(2, counted(2)));
  assert_eq!(scan.proposal(), Some(2));
  assert!(!scan.offer(3, RouteeMailboxLoad::Suspended));
  assert_eq!(scan.proposal(), Some(2));
}

#[test]
fn the_second_pass_starts_from_the_first_pass_proposal() {
  let mut scan = SmallestMailboxScan::new();
  let uncounted = RouteeMailboxLoad::Open { processing: false, depth: MailboxDepth::Uncounted };
  assert!(!scan.offer(0, uncounted));
  assert!(!scan.offer(1, uncounted));
  assert_eq!(scan.proposal(), Some(0));
  assert!(!scan.offer(0, counted(4)));
  assert!(!scan.offer(1, counted(2)));
  assert_eq!(scan.proposal(), Some(1));
}

#[test]
fn a_suspended_routee_is_still_proposed_when_it_is_alone() {
  let mut scan = SmallestMailboxScan::new();
  assert!(!scan.offer(0, RouteeMailboxLoad::Suspended));
  assert_eq!(scan.proposal(), Some(0));
}

#[test]
fn a_scan_that_saw_no_routee_settles_on_no_routee() {
  let scan = SmallestMailboxScan::new();
  assert_eq!(scan.settle(false), SmallestMailboxChoice::NoRoutee);
  assert_eq!(scan.settle(true), SmallestMailboxChoice::NoRoutee);
}

#[test]
fn a_live_proposal_is_the_choice() {
  let mut scan = SmallestMailboxScan::new();
  assert!(!scan.offer(2, counted(4)));
  assert_eq!(scan.settle(false), SmallestMailboxChoice::Routee(2));
}

#[test]
fn a_proposal_that_stopped_after_the_scan_falls_back_to_any_routee() {
  let mut scan = SmallestMailboxScan::new();
  assert!(!scan.offer(2, counted(4)));
  assert_eq!(scan.settle(true), SmallestMailboxChoice::AnyRoutee);
}
