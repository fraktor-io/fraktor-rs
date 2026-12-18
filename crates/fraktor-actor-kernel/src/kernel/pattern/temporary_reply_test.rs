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

//! Unit tests for the single way a temporary reply address ends.

use alloc::string::String;
use alloc::vec::Vec;
use std::sync::Mutex;

use super::TemporaryReply;
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::{next_actor_id, next_actor_ref, ActorRef, SystemRoute};
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::Terminated;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::message::Message;
use crate::kernel::pattern::{
  temporary_reply::ReplyOutcome, temporary_reply::ReplySink, temporary_reply::ReplyWatchers,
};
use crate::kernel::routing::AskTimeoutException;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

/// Records what the address handed over and what it told its watchers.
use std::hint;
#[derive(Default)]
struct RecordingSink {
  events: Mutex<Vec<String>>,
}

impl RecordingSink {
  fn events(&self) -> Vec<String> {
    self.events.lock().unwrap().clone()
  }

  fn record(&self, event: &str) {
    self.events.lock().unwrap().push(String::from(event));
  }
}

impl ReplySink for RecordingSink {
  fn deliver(&self, outcome: ReplyOutcome, watchers: ReplyWatchers) {
    TemporaryReply::<Self>::notify_watchers(watchers, |notice| self.guard(notice));
    self.record(match outcome {
      | ReplyOutcome::Reply(_) => "reply",
      | ReplyOutcome::TimedOut(_) => "timed out",
      | ReplyOutcome::Stopped => "stopped",
    });
  }

  fn guard(&self, notice: &mut dyn FnMut()) {
    self.record("notice");
    notice();
  }
}

struct Fixture {
  _system: ActorSystem,
  address: ActorRef,
  watchers: [ActorRef; 2],
}

fn fixture() -> Fixture {
  let mut system = ActorSystem::new("TemporaryReplySpec", Arc::new(ChannelBoundary::new()));
  let address = system.function_ref("address", |_: Option<&ActorRef>, _: Message| {});
  let watchers = [
    system.function_ref("first", |_: Option<&ActorRef>, _: Message| {}),
    system.function_ref("second", |_: Option<&ActorRef>, _: Message| {}),
  ];
  Fixture { _system: system, address, watchers }
}

fn watch(reply: &TemporaryReply<RecordingSink>, address: &ActorRef, watcher: &ActorRef) {
  TemporaryReply::route_system_message(
    Some(reply),
    SystemMessage::Watch { watchee: address.clone(), watcher: watcher.clone() },
    address.clone(),
  );
}

#[test]
fn the_first_end_decides_the_outcome_and_tells_each_watcher_once() {
  let fixture = fixture();
  let reply = TemporaryReply::new(RecordingSink::default());
  for watcher in &fixture.watchers {
    watch(&reply, &fixture.address, watcher);
  }
  watch(&reply, &fixture.address, &fixture.watchers[0]);

  assert!(reply.finish(ReplyOutcome::Reply(Message::new("answer"))));
  assert!(!reply.stop(), "a stop after the reply does not end the address again");
  assert!(!reply.finish(ReplyOutcome::TimedOut(AskTimeoutException::new(String::from("late")))));

  assert_eq!(reply.sink.events(), ["notice", "notice", "reply"]);
}

#[test]
fn a_stop_ends_a_pending_address_as_stopped() {
  let fixture = fixture();
  let reply = TemporaryReply::new(RecordingSink::default());
  watch(&reply, &fixture.address, &fixture.watchers[0]);

  assert!(reply.stop());
  assert!(!reply.finish(ReplyOutcome::Reply(Message::new("late"))));

  assert_eq!(reply.sink.events(), ["notice", "stopped"]);
}

#[test]
fn an_unwatched_watcher_is_not_told() {
  let fixture = fixture();
  let reply = TemporaryReply::new(RecordingSink::default());
  watch(&reply, &fixture.address, &fixture.watchers[0]);
  TemporaryReply::route_system_message(
    Some(&reply),
    SystemMessage::Unwatch { watchee: fixture.address.clone(), watcher: fixture.watchers[0].clone() },
    fixture.address,
  );

  assert!(reply.finish(ReplyOutcome::TimedOut(AskTimeoutException::new(String::from("expired")))));

  assert_eq!(reply.sink.events(), ["timed out"]);
}

#[test]
fn a_watch_that_reaches_an_ended_address_is_not_kept() {
  let fixture = fixture();
  let reply = TemporaryReply::new(RecordingSink::default());
  assert!(reply.stop());

  watch(&reply, &fixture.address, &fixture.watchers[0]);

  assert!(reply.watchers.with(|watchers| watchers.is_none()), "the ended address keeps no watcher");
  assert_eq!(reply.sink.events(), ["stopped", "notice"], "the notice to the late watcher runs under the guard");
}

/// An address whose route owns `reply`, as the ask's reply address does, and
/// whose handler records what reaches it.
fn address_owning(
  fixture: &Fixture,
  reply: Option<Arc<TemporaryReply<RecordingSink>>>,
  received: Arc<Mutex<Vec<Message>>>,
) -> ActorRef {
  let handler = move |_: &ActorRef, message: Message| received.lock().unwrap().push(message);
  let boundary = Arc::new(FunctionBoundary::new(Arc::new(handler)));
  let route: SystemRoute = Arc::new(move |message, recipient| {
    TemporaryReply::route_system_message(reply.as_deref(), message, recipient);
  });
  let root = fixture.address.path().root().clone();
  let path = Arc::new(ActorPath::from_root(root).with_child("temp").with_child("owner"));
  ActorRef::for_temporary_reply(next_actor_id(), path, boundary, route)
}

#[test]
fn a_watched_address_does_not_keep_its_own_state_alive() {
  let fixture = fixture();
  let reply = Arc::new(TemporaryReply::new(RecordingSink::default()));
  let state = Arc::downgrade(&reply);
  let address = address_owning(&fixture, Some(reply), Arc::default());

  drop(
    address
      .send_system_message(SystemMessage::Watch { watchee: address.clone(), watcher: fixture.watchers[0].clone() }),
  );
  drop(address);

  assert!(state.upgrade().is_none(), "the watchers held the address that owns the state");
}

#[test]
fn a_death_watch_notification_reaches_an_ended_address_as_terminated() {
  let fixture = fixture();
  let received = Arc::new(Mutex::new(Vec::new()));
  let address = address_owning(&fixture, None, received.clone());

  drop(address.send_system_message(SystemMessage::DeathWatchNotification {
    actor: fixture.watchers[0].clone(),
    existence_confirmed: true,
    address_terminated: false,
  }));

  let received = received.lock().unwrap();
  assert_eq!(received.len(), 1);
  let terminated = received[0].downcast_ref::<Terminated>().expect("a Terminated reached the address");
  assert_eq!(terminated.target(), &fixture.watchers[0]);
}

/// Runs its closure when dropped.
struct OnDrop<F: FnMut()>(F);

impl<F: FnMut()> Drop for OnDrop<F> {
  fn drop(&mut self) {
    (self.0)();
  }
}

#[test]
fn a_watcher_dropped_by_the_end_can_reenter_the_address() {
  let fixture = fixture();
  let reply = Arc::new(TemporaryReply::new(RecordingSink::default()));
  let reentered = Arc::new(Mutex::new(None));
  let watcher = {
    let state = Arc::downgrade(&reply);
    let reentered = reentered.clone();
    let guard = OnDrop(move || *reentered.lock().unwrap() = Some(state.upgrade().map(|reply| reply.stop())));
    let handler = move |_: &ActorRef, _: Message| {
      hint::black_box(&guard);
    };
    let root = fixture.address.path().root().clone();
    next_actor_ref(
      ActorPath::from_root(root).with_child("temp").with_child("dropped-watcher"),
      Arc::new(FunctionBoundary::new(Arc::new(handler))),
    )
  };
  watch(&reply, &fixture.address, &watcher);
  drop(watcher);
  assert_eq!(*reentered.lock().unwrap(), None, "the watchers hold the only watcher");

  assert!(reply.stop());

  assert_eq!(*reentered.lock().unwrap(), Some(Some(false)), "the dropped watcher reentered the ended address");
  assert_eq!(reply.sink.events(), ["notice", "stopped"]);
}
