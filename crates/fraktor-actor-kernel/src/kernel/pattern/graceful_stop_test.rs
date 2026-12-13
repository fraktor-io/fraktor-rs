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

//! Unit tests for when `graceful_stop` stops watching its target: when the
//! stop settles, and at the deadline when nobody reads the result.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::cell::{Cell, RefCell};
use core::time::Duration;
use std::sync::Mutex;
use std::thread;

use super::*;
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::pattern::ask_protocol::{TimerCancel, TimerDecision};
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;
use fraktor_actor_kernel_domain::actor::Address;

use crate::kernel::actor::supervision::ActorError;
use core::mem;
use std::thread_local;

mod graceful_stop_mbt_test;

thread_local! {
  static DECISIONS: RefCell<Vec<TimerDecision>> = const { RefCell::new(Vec::new()) };
  static CANCELLED: Cell<usize> = const { Cell::new(0) };
}

/// A deadline timer the test runs by hand; it counts the cancels.
const CAPTURED: AskTimer = AskTimer { schedule_after: capture, now: AskTimer::LINKED.now };

fn capture(_delay: Duration, decide: TimerDecision) -> TimerCancel {
  DECISIONS.with(|decisions| decisions.borrow_mut().push(decide));
  Box::new(|| CANCELLED.with(|cancelled| cancelled.set(cancelled.get() + 1)))
}

fn cancelled() -> usize {
  CANCELLED.with(Cell::get)
}

/// Runs the captured decisions and their deliveries, as the timer would.
fn run_the_timer() {
  let decisions = DECISIONS.with(|decisions| mem::take(&mut *decisions.borrow_mut()));
  assert!(!decisions.is_empty(), "the stop armed its deadline");
  for decide in decisions {
    if let Some(delivery) = decide() {
      delivery();
    }
  }
}

#[derive(Debug, PartialEq, Eq)]
enum Seen {
  Watch(ActorRef),
  Unwatch(ActorRef),
}

fn recording_target() -> (ActorRef, Arc<Mutex<Vec<Seen>>>) {
  let seen = Arc::new(Mutex::new(Vec::new()));
  let log = seen.clone();
  let root = RootActorPath::new(Address::new("pekko", "GracefulStop"));
  let target = next_actor_ref(ActorPath::from_root(root).with_child("target"), Arc::new(ChannelBoundary::new()))
    .with_system_route(Arc::new(move |message, _| match message {
      | SystemMessage::Watch { watcher, .. } => log.lock().unwrap().push(Seen::Watch(watcher)),
      | SystemMessage::Unwatch { watcher, .. } => log.lock().unwrap().push(Seen::Unwatch(watcher)),
      | _ => {},
    }));
  (target, seen)
}

fn watcher_of(seen: &Mutex<Vec<Seen>>) -> ActorRef {
  match seen.lock().unwrap().first() {
    | Some(Seen::Watch(watcher)) => watcher.clone(),
    | other => panic!("the stop watches the target first, saw {other:?}"),
  }
}

const LONG: Duration = Duration::from_secs(60);

#[test]
fn a_stop_that_times_out_unwatches_the_target_at_the_deadline_unread() {
  let (target, seen) = recording_target();
  let timeout = Duration::from_millis(1);
  let _unread = graceful_stop_on(&target, timeout, Message::new(PoisonPill), CAPTURED);
  let watcher = watcher_of(&seen);

  thread::sleep(timeout * 5);
  run_the_timer();

  assert_eq!(*seen.lock().unwrap(), [Seen::Watch(watcher.clone()), Seen::Unwatch(watcher)]);
}

#[test]
fn a_stop_whose_target_terminated_keeps_the_watch_and_cancels_its_deadline() {
  let (target, seen) = recording_target();
  let stop = graceful_stop_on(&target, LONG, Message::new(PoisonPill), CAPTURED);
  let watcher = watcher_of(&seen);
  let before = cancelled();

  drop(watcher.send_system_message(SystemMessage::DeathWatchNotification {
    actor: target.clone(),
    existence_confirmed: true,
    address_terminated: false,
  }));

  assert_eq!(*seen.lock().unwrap(), [Seen::Watch(watcher)]);
  assert_eq!(cancelled(), before + 1, "the settled stop cancels its deadline");
  assert!(matches!(stop.try_await_result(Duration::ZERO), Ok(true)));
}

#[test]
fn a_stop_answered_by_another_message_unwatches_the_target_at_once() {
  let (target, seen) = recording_target();
  let stop = graceful_stop_on(&target, LONG, Message::new(PoisonPill), CAPTURED);
  let watcher = watcher_of(&seen);
  let before = cancelled();
  let root = RootActorPath::new(Address::new("pekko", "GracefulStop"));
  let sender = next_actor_ref(ActorPath::from_root(root).with_child("other"), Arc::new(ChannelBoundary::new()));

  watcher.tell("not a Terminated", sender);

  assert_eq!(*seen.lock().unwrap(), [Seen::Watch(watcher.clone()), Seen::Unwatch(watcher)]);
  assert_eq!(cancelled(), before + 1, "the settled stop cancels its deadline");
  assert!(matches!(stop.try_await_result(Duration::ZERO), Ok(false)));
}

// `gracefulStop` sends the stop message with `target.tell(stopMessage,
// Actor.noSender)` (`GracefulStopSupport.scala:64`), and the target reads
// `deadLetters` as its sender (`ActorCell.scala:615-619`, `Envelope.apply`).
#[test]
fn the_stop_message_reaches_the_target_from_dead_letters() {
  use crate::kernel::actor::actor_system::ActorSystem;
  use crate::kernel::actor::{Actor, ActorContext, Props};

  struct StopsOnRecord(Arc<Mutex<Vec<ActorRef>>>);

  impl Actor for StopsOnRecord {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      self.0.lock().unwrap().push(context.sender());
      let me = context.self_ref();
      context.stop(&me);
      Ok(())
    }
  }

  let mut system = ActorSystem::new("GracefulStopSender", Arc::new(ChannelBoundary::new()));
  let senders = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&senders);
  let target = system.actor_of(Props::new(move || StopsOnRecord(Arc::clone(&recorded))));
  system.run_until_idle();

  let stopped = graceful_stop_with(&target, Duration::from_secs(5), Message::new("stop"));
  system.run_until_idle();

  assert!(stopped.is_completed());
  assert_eq!(*senders.lock().unwrap(), alloc::vec![system.dead_letters()]);
}

// `gracefulStop` sends the stop message from `Actor.noSender`, and
// `FunctionRef.!` hands that `null` to its function as it is
// (`ActorRef.scala:868-873`).
#[test]
fn the_stop_message_reaches_a_function_reference_from_no_sender() {
  use crate::kernel::actor::actor_system::ActorSystem;

  let mut system = ActorSystem::new("GracefulStopFunctionSender", Arc::new(ChannelBoundary::new()));
  let senders = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&senders);
  let target = system.function_ref("target", move |sender: Option<&ActorRef>, _: Message| {
    recorded.lock().unwrap().push(sender.cloned());
  });

  let _stopping = graceful_stop_with(&target, Duration::from_secs(5), Message::new("stop"));
  system.run_until_idle();

  assert_eq!(*senders.lock().unwrap(), alloc::vec![None]);
}
