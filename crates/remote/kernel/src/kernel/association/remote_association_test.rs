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

use alloc::vec;

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel_domain::association_state::OutboundMessageKind;

use super::{RemoteAssociation, DEFAULT_CONTROL_BUFFER_SIZE};
use crate::kernel::{
  association::{RoutedSend, RoutedSendOutcome},
  control_junction::{JunctionMessage, OutboundControlAction},
};

fn association() -> RemoteAssociation<usize> {
  RemoteAssociation::new(1, Address::with_host_port("pekko", "peer", "127.0.0.1", 2551), 0)
}

fn route_control(association: &mut RemoteAssociation<usize>, message: usize) -> OutboundControlAction<usize> {
  let send = RoutedSend {
    kind: OutboundMessageKind::ControlMessage,
    path: "/system/control",
    path_uid: 0,
    payload_len: 8,
    message,
  };
  match association.send_routed(send).expect("within the frame budget") {
    | RoutedSendOutcome::Control { decision, action } => {
      assert_eq!((decision.stream_id(), decision.queue_index()), (1, 0));
      action
    },
    | other => panic!("expected the control junction to take the message, got {other:?}"),
  }
}

#[test]
fn routed_control_message_is_returned_when_downstream_demand_is_pending() {
  let mut association = association();
  assert!(association.outbound_control_mut().request(1).is_empty());

  assert_eq!(route_control(&mut association, 7), OutboundControlAction::Emit(JunctionMessage::Control(7)));
  assert_eq!(association.pending_control(), 0);

  assert_eq!(route_control(&mut association, 8), OutboundControlAction::Buffered);
  assert_eq!(association.outbound_control_mut().request(1), vec![JunctionMessage::Control(8)]);
}

#[test]
fn routed_control_message_is_returned_as_dropped_when_the_buffer_is_full() {
  let mut association = association();
  for message in 0..DEFAULT_CONTROL_BUFFER_SIZE {
    assert_eq!(route_control(&mut association, message), OutboundControlAction::Buffered);
  }

  assert_eq!(route_control(&mut association, 99), OutboundControlAction::Dropped(JunctionMessage::Control(99)));
  assert_eq!(association.pending_control(), DEFAULT_CONTROL_BUFFER_SIZE);
  assert_eq!(association.outbound_control_mut().dropped_control_count(), 1);
}

#[test]
fn routed_control_message_is_returned_as_dropped_after_the_junction_stopped() {
  let mut association = association();
  assert!(association.outbound_control_mut().stop().is_empty());

  assert_eq!(route_control(&mut association, 5), OutboundControlAction::Dropped(JunctionMessage::Control(5)));
  assert_eq!(association.pending_control(), 0);
}
