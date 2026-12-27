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

use alloc::{vec, vec::Vec};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel_domain::association_state::OutboundMessageKind;

use super::{RemoteAssociation, DEFAULT_CONTROL_BUFFER_SIZE, DEFAULT_SYS_MSG_QUEUE_CAPACITY};
use crate::kernel::{
  association::{RoutedSend, RoutedSendOutcome},
  control_junction::{JunctionMessage, OutboundControlAction},
  large_message::LargeMessageRouter,
  system_message::delivery::SendRefusal,
};

fn association() -> RemoteAssociation<usize> {
  RemoteAssociation::new(1, Address::with_host_port("pekko", "peer", "127.0.0.1", 2551), 0)
}

fn route(
  association: &mut RemoteAssociation<usize>,
  kind: OutboundMessageKind,
  path: &str,
  message: usize,
) -> RoutedSendOutcome<usize> {
  let send = RoutedSend { kind, path, path_uid: 0, selection: &[], payload_len: 8, message };
  association.send_routed(send).expect("within the frame budget")
}

fn route_control(association: &mut RemoteAssociation<usize>, message: usize) -> OutboundControlAction<usize> {
  match route(association, OutboundMessageKind::ControlMessage, "/system/control", message) {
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

#[test]
fn only_control_messages_use_the_side_channel() {
  let mut association = association();
  association.set_router(
    LargeMessageRouter::with_defaults()
      .with_priority_destinations(vec!["/system/remote-watcher".into()])
      .expect("valid destination"),
  );
  let kinds = [
    (OutboundMessageKind::DaemonMsgCreate, "/remote"),
    (OutboundMessageKind::ActorSelectionPriority, "/"),
    (OutboundMessageKind::ClearSystemMessageDelivery, "/"),
    (OutboundMessageKind::UserMessage, "/system/remote-watcher"),
  ];
  let per_kind = DEFAULT_CONTROL_BUFFER_SIZE + 1;
  let mut sent = 0;
  for (kind, path) in kinds {
    for _ in 0..per_kind {
      let routed = route(&mut association, kind, path, sent);
      let RoutedSendOutcome::Queued(decision) = routed else { panic!("message {sent} was not queued: {routed:?}") };
      assert_eq!((decision.stream_id(), decision.queue_index()), (1, 0));
      sent += 1;
    }
  }

  assert_eq!(association.pending_control(), 0);
  assert_eq!(association.router().pending_control(), sent);
  for message in 0..sent {
    assert_eq!(association.router_mut().poll_control(), Some(message));
  }
}

#[test]
fn full_control_queue_returns_the_system_message_and_quarantines_a_known_peer() {
  for peer in [None, Some(10)] {
    let mut association = association();
    if let Some(uid) = peer {
      association.apply_handshake_uid(uid, 1);
    }
    for message in 0..DEFAULT_SYS_MSG_QUEUE_CAPACITY {
      let routed = route(&mut association, OutboundMessageKind::SystemMessage, "/system/watch", message);
      assert!(matches!(routed, RoutedSendOutcome::Queued(_)), "message {message}: {routed:?}");
    }

    assert_eq!(
      route(&mut association, OutboundMessageKind::SystemMessage, "/system/watch", 9999),
      RoutedSendOutcome::Refused { reason: SendRefusal::QueueFull, message: 9999 }
    );
    assert_eq!(association.is_quarantined(), peer.is_some());
  }
}

#[test]
fn quarantine_returns_the_refused_message() {
  let mut association = association();
  association.apply_handshake_uid(10, 1);
  association.quarantine_uid(10, false, 2);

  for kind in [OutboundMessageKind::UserMessage, OutboundMessageKind::SystemMessage] {
    assert_eq!(
      route(&mut association, kind, "/user/a", 7),
      RoutedSendOutcome::Refused { reason: SendRefusal::Quarantined, message: 7 }
    );
  }
}

#[test]
fn the_termination_hint_goes_to_every_queue_in_use() {
  let mut association = association();
  let router = LargeMessageRouter::new(Vec::new(), 2, 32 * 1024, 32 * 1024).expect("two lanes");
  association.set_router(router.clone());
  assert_eq!(association.send_termination_hint(&7), 4);
  let queues = association.router();
  assert_eq!((queues.pending_control(), queues.pending_large(), queues.pending_ordinary()), (1, 1, 2));

  association.set_router(router.with_large_channel_enabled(false));
  assert_eq!(association.send_termination_hint(&7), 3);
  assert_eq!(association.router().pending_large(), 0);
}

#[test]
fn a_quarantined_association_gets_no_termination_hint() {
  let mut association = association();
  association.apply_handshake_uid(10, 1);
  association.quarantine_uid(10, false, 2);
  assert_eq!(association.send_termination_hint(&7), 0);
  assert_eq!(association.router().pending_control(), 0);
}
