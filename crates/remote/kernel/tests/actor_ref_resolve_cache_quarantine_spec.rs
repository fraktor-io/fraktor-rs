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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/
//! ActorRefResolveCacheQuarantineSpec.scala` (Pekko v2.0.0) onto `QuarantineAssociation`.

extern crate fraktor_remote_testkit;

use fraktor_remote_kernel::kernel::quarantine::{
  association::{QuarantineAssociation, QuarantineSendOutcome},
  inbound_quarantine_check::{InboundPacket, InboundPacketKind},
};
use fraktor_remote_kernel_domain::{framing::StreamId, quarantine::QuarantineStreamState};

#[test]
fn not_use_cached_quarantined_association() {
  let mut assoc = QuarantineAssociation::default();
  assert!(assoc.handshake(1));
  assert_eq!(assoc.offer_ordinary(), QuarantineSendOutcome::OrdinarySent(1));
  assert!(assoc.request_quarantine(1, false));
  assert_eq!(assoc.begin_notice(), Some((1, false)));
  assert!(assoc.finish_notice() && assoc.stop_idle_lanes());
  assert_eq!(assoc.streams(), QuarantineStreamState::Idle);
  assert!(assoc.is_quarantined(1));
  assert!(!assoc.remove_unused() && assoc.tick_unused() && !assoc.remove_unused() && assoc.tick_unused());
  assert!(assoc.remove_unused());
  assert_eq!(assoc.streams(), QuarantineStreamState::Removed);
  assert_eq!(assoc.send_probe(), QuarantineSendOutcome::Dropped);
  assert_eq!(assoc.send_control(), QuarantineSendOutcome::Dropped);
  assert_eq!(assoc.offer_ordinary(), QuarantineSendOutcome::Dropped);
  assert!(assoc.recreate() && assoc.handshake(2));
  assert_eq!(assoc.offer_ordinary(), QuarantineSendOutcome::OrdinarySent(2));
  assert!(assoc.defer_inbound(InboundPacket::new(2, StreamId::Ordinary, InboundPacketKind::Payload, false)));
  let decision = assoc.check_inbound().expect("client 2 delivery");
  assert!(decision.delivered() && !decision.replied());
}
