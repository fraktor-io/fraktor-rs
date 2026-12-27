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

//! Decisions exercised by inbound stages.
use super::{
  decide_inbound_gate, on_termination_hint, registration_candidate, InboundGateAction, TerminationHintAction,
};

#[test]
fn control_alone_cannot_admit_an_unknown_origin_or_replace_a_sender() {
  assert_eq!(decide_inbound_gate(false, false, false, true), InboundGateAction::DropUnauthenticated);
  assert_eq!(on_termination_hint(true, false), TerminationHintAction::LogMissingSender);
}

#[test]
fn peer_registration_uses_history_instead_of_numeric_order() {
  for uid in [0, 1, u64::MAX] {
    assert_eq!(registration_candidate(uid, false, false), Some(uid));
    assert_eq!(registration_candidate(uid, true, false), None);
    assert_eq!(registration_candidate(uid, false, true), None);
    assert_eq!(registration_candidate(uid, true, true), None);
  }
}
