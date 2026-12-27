// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::{next_outbound_slot, route_inbound_control, InboundControlAction::*, OutboundControlPick::*};

#[test]
fn queued_traffic_precedes_a_fresh_offer() {
  assert_eq!(next_outbound_slot(false, false), Wait);
  assert_eq!(next_outbound_slot(false, true), EmitSysMsg);
  for upstream in [true, false] {
    assert_eq!(next_outbound_slot(true, upstream), EmitControl);
  }
}

#[test]
fn a_control_never_reaches_downstream() {
  assert_eq!(route_inbound_control(true, true), NotifyObservers);
  assert_eq!(route_inbound_control(true, false), DropUnobservedControl);
  for observers in [true, false] {
    assert_eq!(route_inbound_control(false, observers), ForwardToNextStage);
  }
}

#[test]
fn expiry_is_strict_and_requires_pending_messages() {
  assert!(!super::delivery_expired(true, 5, 5));
  assert!(super::delivery_expired(true, 6, 5));
  assert!(!super::delivery_expired(false, i64::MAX, 0));
}
