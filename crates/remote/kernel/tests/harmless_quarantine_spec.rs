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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/HarmlessQuarantineSpec.scala`
//! (Pekko v2.0.0) onto `QuarantineAssociation` and `InboundQuarantineCheck`.

extern crate fraktor_remote_testkit;

use fraktor_remote_kernel::kernel::quarantine::{
  association::{QuarantineAssociation, QuarantineNotice, QuarantineSendOutcome},
  inbound_quarantine_check::{InboundPacket, InboundPacketKind},
};
use fraktor_remote_kernel_domain::framing::StreamId;

const REMOTE_UID: u64 = 101;

#[test]
fn eliminate_quarantined_association_when_not_used_echo_test() {
  let mut assoc = QuarantineAssociation::default();
  assert!(assoc.handshake(REMOTE_UID));
  assert_eq!(assoc.offer_ordinary(), QuarantineSendOutcome::OrdinarySent(REMOTE_UID));
  assert!(assoc.request_quarantine(REMOTE_UID, false));
  assert!(assoc.is_quarantined(REMOTE_UID) && !assoc.quarantined_but_harmless(REMOTE_UID));
  assert_eq!(assoc.begin_notice(), Some((REMOTE_UID, false)));
  assert_eq!(assoc.notice(), QuarantineNotice::Publishing { uid: REMOTE_UID, harmless: false });
  assert_eq!(assoc.offer_ordinary(), QuarantineSendOutcome::Dropped);
  assert!(assoc.finish_notice());
  let packet = InboundPacket::ordinary(REMOTE_UID, InboundPacketKind::Payload, false);
  assert_eq!(packet, InboundPacket::new(REMOTE_UID, StreamId::Ordinary, InboundPacketKind::Payload, false));
  assert!(assoc.defer_inbound(packet));
  let d = assoc.check_inbound().expect("parked payload checked");
  assert!(!d.delivered() && d.replied());
}

#[test]
fn eliminate_quarantined_association_when_not_used_echo_test_harmless() {
  let mut assoc = QuarantineAssociation::default();
  assert!(assoc.handshake(REMOTE_UID) && assoc.request_quarantine(REMOTE_UID, true));
  assert!(assoc.is_quarantined(REMOTE_UID) && assoc.quarantined_but_harmless(REMOTE_UID));
  assert_eq!(assoc.begin_notice(), Some((REMOTE_UID, true)));
  assert!(assoc.finish_notice());
  let packet = InboundPacket::ordinary(REMOTE_UID, InboundPacketKind::Payload, false);
  assert_eq!(packet, InboundPacket::new(REMOTE_UID, StreamId::Ordinary, InboundPacketKind::Payload, false));
  assert!(assoc.defer_inbound(packet));
  let default_d = assoc.check_inbound().expect("default harmless check");
  assert!(!default_d.delivered() && !default_d.replied());
  assert!(assoc.defer_inbound(InboundPacket::new(REMOTE_UID, StreamId::Ordinary, InboundPacketKind::Payload, true)));
  let legacy_d = assoc.check_inbound().expect("propagated harmless check");
  assert!(!legacy_d.delivered() && legacy_d.replied());
}
