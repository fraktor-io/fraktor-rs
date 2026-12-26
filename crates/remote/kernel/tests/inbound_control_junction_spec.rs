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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/InboundControlJunctionSpec.scala`
//! (Pekko v2.0.0, 1 case).

extern crate fraktor_remote_testkit;

use fraktor_remote_kernel::kernel::control_junction::{InboundControlAction, InboundControlJunction, JunctionMessage};

#[test]
fn control_messages_must_be_emitted_via_side_channel() {
  let mut junction = InboundControlJunction::new();
  let observer = junction.attach().expect("attach observer");
  let mut observed = Vec::new();
  let mut downstream = Vec::new();

  assert!(junction.request(10));

  for incoming in [
    JunctionMessage::Ordinary("msg1"),
    JunctionMessage::Control("Control1"),
    JunctionMessage::Control("Control2"),
    JunctionMessage::Ordinary("msg2"),
    JunctionMessage::Control("Control3"),
  ] {
    match junction.on_push(incoming) {
      | InboundControlAction::ForwardDownstream(msg) => downstream.push(msg),
      | InboundControlAction::NotifyControl { observers, message, pull_upstream } => {
        assert_eq!((observers, pull_upstream), (vec![observer], true));
        observed.push(message);
      },
      | InboundControlAction::Dropped(msg) => panic!("unexpected drop: {msg:?}"),
    }
  }

  assert_eq!(
    (downstream, observed, junction.demand()),
    (vec!["msg1", "msg2"], vec!["Control1", "Control2", "Control3"], 8)
  );
  assert_eq!(
    (junction.stop(), junction.is_stopped(), junction.stop(), junction.attach()),
    (vec![observer], true, vec![], None)
  );
}
