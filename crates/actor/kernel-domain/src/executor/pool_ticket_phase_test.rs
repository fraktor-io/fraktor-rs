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

//! Unit tests for [`PoolTicketPhase`] (#2889).

use super::PoolTicketPhase;

use PoolTicketPhase::{LeftEarly, Offered, Over, StartedEarly, Waiting};

const ALL: [PoolTicketPhase; 5] = [Offered, StartedEarly, LeftEarly, Waiting, Over];

#[test]
fn only_an_accepted_ticket_that_has_not_started_carries_a_settle() {
  assert_eq!(ALL.map(PoolTicketPhase::carries_settle), [false, false, false, true, false]);
  assert_eq!(Offered.answered(true), Waiting);
  assert_eq!(Offered.answered(false), Over);
}

#[test]
fn a_ticket_that_has_started_or_gone_never_carries_a_settle_again() {
  for phase in ALL {
    for accepted in [false, true] {
      assert!(!phase.started().answered(accepted).carries_settle(), "{phase:?} started, {accepted}");
      assert!(!phase.left().answered(accepted).carries_settle(), "{phase:?} left, {accepted}");
    }
  }
}

#[test]
fn a_ticket_that_has_gone_does_not_serve_its_offerer() {
  assert!(Offered.serves_offerer(true));
  assert!(Offered.started().serves_offerer(true));
  assert!(!Offered.left().serves_offerer(true));
  assert!(ALL.iter().all(|phase| !phase.serves_offerer(false)));
}

#[test]
fn a_ticket_leaves_its_work_to_the_caller_only_inside_the_offer_or_a_handing_loop() {
  assert_eq!(ALL.map(|phase| phase.leaves_to_caller(true, false)), [true, false, false, false, false]);
  assert_eq!(ALL.map(|phase| phase.leaves_to_caller(false, false)), [false; 5]);
  assert_eq!(ALL.map(|phase| phase.leaves_to_caller(false, true)), [true; 5]);
}
