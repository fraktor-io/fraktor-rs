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

use super::PermitAcquireDecision;

#[test]
fn the_holding_context_reuses_its_permit_even_when_waiting_is_forbidden() {
  assert!(matches!(PermitAcquireDecision::decide(true, false, true, false, true), PermitAcquireDecision::Reuse));
}

#[test]
fn a_free_permit_is_taken_even_when_waiting_is_forbidden() {
  assert!(matches!(PermitAcquireDecision::decide(false, true, true, false, true), PermitAcquireDecision::Take));
}

#[test]
fn a_caller_that_can_wait_chooses_handover_even_when_deferral_is_available() {
  assert!(matches!(PermitAcquireDecision::decide(false, false, true, true, true), PermitAcquireDecision::Wait));
}

#[test]
fn a_pooled_ticket_defers_when_the_busy_permit_supports_handover_but_the_caller_cannot_wait() {
  assert!(matches!(PermitAcquireDecision::decide(false, false, true, false, true), PermitAcquireDecision::Defer));
}

#[test]
fn a_busy_permit_refuses_the_caller_when_neither_waiting_nor_deferral_is_possible() {
  assert!(matches!(PermitAcquireDecision::decide(false, false, true, false, false), PermitAcquireDecision::Refuse));
}

#[test]
fn a_busy_non_waiting_permit_refuses_both_waiting_callers_and_deferrable_tickets() {
  assert!(matches!(PermitAcquireDecision::decide(false, false, false, true, false), PermitAcquireDecision::Refuse));
  assert!(matches!(PermitAcquireDecision::decide(false, false, false, false, true), PermitAcquireDecision::Refuse));
}
