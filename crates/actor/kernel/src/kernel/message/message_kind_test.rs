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

use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;

use fraktor_actor_domain::actor::Address;

use super::MessageKind;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorControl;
use crate::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_ref::next_actor_ref,
    actor_selection::ActorSelectionMessage,
    death_watch::AddressTerminated,
    timer::{InfluenceReceiveTimeoutTimerMsg, NotInfluenceReceiveTimeoutTimerMsg, TimerMsgHeader, TimerOwnerId},
    Identify, Kill, PoisonPill, Terminated,
  },
  executor::FunctionBoundary,
  message::{AutoReceivedKind, Message},
  sync::Arc,
};

/// Returns which auto-received message `payload` is, if it is one.
fn auto_received<M: Any + Send + Sync>(payload: M) -> Option<AutoReceivedKind> {
  match MessageKind::of(&Message::new(payload)) {
    | MessageKind::AutoReceived(kind) => Some(kind),
    | _ => None,
  }
}

/// The cases of `ActorCell.scala:591-597`.
#[test]
fn the_cell_handles_what_pekko_auto_receives() {
  let path = ActorPath::from_root(RootActorPath::new(Address::new("fraktor", "kinds"))).with_child("stopped");
  let terminated = Terminated::new(next_actor_ref(path, Arc::new(FunctionBoundary::ignoring())), true, false);

  let address_terminated = AddressTerminated::new(Address::new("fraktor", "peer"));
  assert_eq!(auto_received(address_terminated), Some(AutoReceivedKind::AddressTerminated));
  assert_eq!(auto_received(PoisonPill), Some(AutoReceivedKind::PoisonPill));
  assert_eq!(auto_received(Kill), Some(AutoReceivedKind::Kill));
  assert_eq!(auto_received(Identify::new(7_i32)), Some(AutoReceivedKind::Identify));
  assert_eq!(auto_received(terminated), Some(AutoReceivedKind::Terminated));
  let selection = ActorSelectionMessage::new(Message::new("text"), Vec::new(), false);
  assert_eq!(auto_received(selection), Some(AutoReceivedKind::Selection));
}

#[test]
fn both_envelopes_of_a_timer_are_a_tick() {
  let header = || TimerMsgHeader { key: String::from("tick"), generation: 1, owner: TimerOwnerId::new() };

  assert_eq!(MessageKind::of(&Message::new(InfluenceReceiveTimeoutTimerMsg(header()))), MessageKind::TimerTick);
  assert_eq!(MessageKind::of(&Message::new(NotInfluenceReceiveTimeoutTimerMsg(header()))), MessageKind::TimerTick);
}

#[cfg(feature = "test-support")]
#[test]
fn what_a_test_asks_is_a_control() {
  let control = ActorControl { sequence: 1, check_receive_timeout: false };

  assert_eq!(MessageKind::of(&Message::new(control)), MessageKind::ActorControl);
}

#[test]
fn any_other_message_is_ordinary() {
  assert_eq!(MessageKind::of(&Message::new("text")), MessageKind::Ordinary);
  assert_eq!(MessageKind::of(&Message::with_display(7_i32)), MessageKind::Ordinary);
}
