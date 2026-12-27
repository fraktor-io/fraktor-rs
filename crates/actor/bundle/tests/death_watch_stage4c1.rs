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

// Behaviour-level regression tests for stage 4c-1 (DeathWatch, #255).
//
// Each test observes only the public ActorSystem / ActorContext / EventStream /
// TestProbe contract so it compiles against the pre-4c-1 tree and locks down
// the Pekko v2.0.0 DeathWatch semantics implemented in 4c-1.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::{DeadLetter, SuppressedDeadLetter},
  Actor, ActorContext, Props, Terminated,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SPEC_SYSTEM_NAME: &str = "DeathWatchStage4c1";
const NO_MSG_WINDOW: Duration = Duration::from_millis(100);
const WAIT_TIMEOUT: Duration = Duration::from_millis(200);

struct Passive;

impl Actor for Passive {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CustomNotice(&'static str);

#[derive(Clone, Debug, PartialEq, Eq)]
struct ObservedTerminated {
  target: ActorRef,
  existence_confirmed: bool,
  address_terminated: bool,
  sender: ActorRef,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SelfWatchReport {
  returned_self: bool,
  is_watching: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CustomEvent {
  Stashed(&'static str, ActorRef),
  Delivered(&'static str, ActorRef),
  UnexpectedTerminated,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ParentTerminatedReport {
  target: ActorRef,
  existence_confirmed: bool,
  address_terminated: bool,
  sender: ActorRef,
  respawned_ok: bool,
  respawned_differs: bool,
}

fn subscribe(spec: &FraktorSpec, probe: &TestProbe, class: EventClass) {
  spec.system().event_stream().subscribe(Some(probe.ref_handle()), class);
}

fn stop_and_await(spec: &mut FraktorSpec, target: &ActorRef) {
  let mut setup = TestProbe::new(spec.system_mut());
  setup.watch(target);
  spec.system_mut().stop(target);
  let notice = setup.expect_msg_terminated_within(WAIT_TIMEOUT);
  assert_eq!(notice.target(), target);
  assert!(spec.system().is_actor_terminated(target));
}

struct WatchTargetActor {
  target: ActorRef,
  probe: ActorRef,
}

impl Actor for WatchTargetActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<&'static str>() {
      match *cmd {
        | "watch" => {
          context.watch(&self.target)?;
        },
        | "stop_and_watch" => {
          context.stop(&self.target);
          context.watch(&self.target)?;
        },
        | _ => {},
      }
      return Ok(());
    }
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      context.tell(
        &self.probe,
        ObservedTerminated {
          target: terminated.target().clone(),
          existence_confirmed: terminated.existence_confirmed(),
          address_terminated: terminated.address_terminated(),
          sender: context.sender(),
        },
      );
    };
    Ok(())
  }
}

enum UnwatchCmd {
  WatchThenUnwatch(ActorRef),
  WatchStopUnwatch(ActorRef),
}

struct UnwatchDriver {
  probe: ActorRef,
}

impl Actor for UnwatchDriver {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<UnwatchCmd>() {
      match cmd {
        | UnwatchCmd::WatchThenUnwatch(target) => {
          context.watch(target)?;
          context.unwatch(target);
          context.tell(&self.probe, "done_closed");
        },
        | UnwatchCmd::WatchStopUnwatch(target) => {
          context.watch(target)?;
          context.stop(target);
          context.unwatch(target);
          context.tell(&self.probe, "done_stopping");
        },
      }
      return Ok(());
    }
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      context.tell(&self.probe, terminated.clone());
    };
    Ok(())
  }
}

struct SelfWatcher {
  probe: ActorRef,
}

impl Actor for SelfWatcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<&'static str>() {
      let me = context.self_ref();
      match *cmd {
        | "watch_self" => {
          let returned = context.watch(&me)?;
          let is_watching = context.is_watching(&me);
          context.tell(&self.probe, SelfWatchReport { returned_self: returned == me, is_watching });
        },
        | "watch_self_with" => {
          let returned = context.watch_with(&me, CustomNotice("self"))?;
          let is_watching = context.is_watching(&me);
          context.tell(&self.probe, SelfWatchReport { returned_self: returned == me, is_watching });
        },
        | _ => {},
      }
    };
    Ok(())
  }
}

struct DeadLettersWatcher {
  probe: ActorRef,
}

impl Actor for DeadLettersWatcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some("watch_dead_letters") = message.downcast_ref::<&'static str>().copied() {
      let dl = context.dead_letters();
      context.watch(&dl)?;
      context.tell(&self.probe, "watched");
      return Ok(());
    }
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      context.tell(&self.probe, terminated.clone());
    };
    Ok(())
  }
}

struct CustomStashWatcher {
  target: ActorRef,
  probe: ActorRef,
  stashing: bool,
}

impl Actor for CustomStashWatcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<&'static str>().copied() {
      match cmd {
        | "watch_with" => {
          context.watch_with(&self.target, CustomNotice("gone"))?;
          context.tell(&self.probe, "watching");
        },
        | "unstash" => {
          self.stashing = false;
          context.unstash_all();
        },
        | _ => {},
      }
      return Ok(());
    }
    if let Some(notice) = message.downcast_ref::<CustomNotice>() {
      let sender = context.sender();
      if self.stashing {
        context.tell(&self.probe, CustomEvent::Stashed(notice.0, sender));
        context.stash()?;
      } else {
        context.tell(&self.probe, CustomEvent::Delivered(notice.0, sender));
      }
      return Ok(());
    }
    if message.is::<Terminated>() {
      context.tell(&self.probe, CustomEvent::UnexpectedTerminated);
    };
    Ok(())
  }
}

struct CellParentWatcher {
  probe: ActorRef,
  child: Option<ActorRef>,
}

impl Actor for CellParentWatcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<&'static str>().copied() {
      match cmd {
        | "spawn_and_watch" => {
          let child = context.actor_of(Props::new(|| Passive), "reusable").expect("initial named child");
          context.watch(&child)?;
          self.child = Some(child.clone());
          context.tell(&self.probe, child);
        },
        | "stop_child" => {
          if let Some(child) = self.child.as_ref() {
            context.stop(child);
          }
        },
        | _ => {},
      }
      return Ok(());
    }
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      let sender = context.sender();
      let respawned = context.actor_of(Props::new(|| Passive), "reusable");
      let original = self.child.as_ref().expect("child was spawned");
      let respawned_ok = respawned.is_ok();
      let respawned_differs = respawned.as_ref().is_ok_and(|next| next != original);
      context.tell(
        &self.probe,
        ParentTerminatedReport {
          target: terminated.target().clone(),
          existence_confirmed: terminated.existence_confirmed(),
          address_terminated: terminated.address_terminated(),
          sender,
          respawned_ok,
          respawned_differs,
        },
      );
    };
    Ok(())
  }
}

#[test]
fn watch_of_a_closed_mailbox_answers_with_a_death_watch_notification() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let target = spec.system_mut().actor_of(Props::new(|| Passive));
  stop_and_await(&mut spec, &target);

  let mut dead_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &dead_listener, EventClass::of::<DeadLetter>());
  let mut suppressed_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &suppressed_listener, EventClass::of::<SuppressedDeadLetter>());

  let mut result_probe = TestProbe::new(spec.system_mut());
  let watcher = spec.system_mut().actor_of(Props::new({
    let target = target.clone();
    let probe = result_probe.ref_handle();
    move || WatchTargetActor { target: target.clone(), probe: probe.clone() }
  }));

  watcher.tell("watch", spec.test_actor());

  let observed: ObservedTerminated = result_probe.expect_msg_type();
  assert_eq!(observed.target, target);
  assert!(!observed.existence_confirmed, "closed mailbox watch must report existence_confirmed == false");
  assert!(!observed.address_terminated, "local closed mailbox watch must report address_terminated == false");
  assert_eq!(observed.sender, target, "Terminated sender must be the watchee");

  result_probe.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));
  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));
  suppressed_listener.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));
  spec.terminate();
}

#[test]
fn watch_queued_behind_terminate_in_same_drain_answers_with_dwn() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let target = spec.system_mut().actor_of(Props::new(|| Passive));

  let mut dead_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &dead_listener, EventClass::of::<DeadLetter>());
  let mut suppressed_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &suppressed_listener, EventClass::of::<SuppressedDeadLetter>());

  let mut result_probe = TestProbe::new(spec.system_mut());
  let watcher = spec.system_mut().actor_of(Props::new({
    let target = target.clone();
    let probe = result_probe.ref_handle();
    move || WatchTargetActor { target: target.clone(), probe: probe.clone() }
  }));

  watcher.tell("stop_and_watch", spec.test_actor());

  let observed: ObservedTerminated = result_probe.expect_msg_type();
  assert_eq!(observed.target, target);
  assert!(
    !observed.existence_confirmed,
    "watch queued behind Terminate in the same drain must report existence_confirmed == false"
  );
  assert!(!observed.address_terminated);
  assert_eq!(observed.sender, target, "Terminated sender must be the watchee");

  result_probe.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));
  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));
  suppressed_listener.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));
  spec.terminate();
}

#[test]
fn watch_of_a_closed_mailbox_with_a_dead_watcher_is_suppressed() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let dead_letters = spec.system().dead_letters();
  let target = spec.system_mut().actor_of(Props::new(|| Passive));
  let dead_watcher = spec.system_mut().actor_of(Props::new(|| Passive));
  stop_and_await(&mut spec, &target);
  stop_and_await(&mut spec, &dead_watcher);

  let mut dead_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &dead_listener, EventClass::of::<DeadLetter>());
  let mut suppressed_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &suppressed_listener, EventClass::of::<SuppressedDeadLetter>());

  spec.system_mut().watch(&dead_watcher, &target);

  let suppressed: SuppressedDeadLetter = suppressed_listener.expect_msg_type();
  assert_eq!(suppressed.sender(), &dead_watcher);
  assert_eq!(suppressed.recipient(), &dead_letters);
  suppressed_listener.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));
  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));
  spec.terminate();
}

#[test]
fn unwatch_of_a_closed_mailbox_is_silent() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let closed_target = spec.system_mut().actor_of(Props::new(|| Passive));
  stop_and_await(&mut spec, &closed_target);

  let live_target = spec.system_mut().actor_of(Props::new(|| Passive));
  let mut stop_probe = TestProbe::new(spec.system_mut());
  stop_probe.watch(&live_target);

  let mut dead_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &dead_listener, EventClass::of::<DeadLetter>());
  let mut suppressed_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &suppressed_listener, EventClass::of::<SuppressedDeadLetter>());

  let mut result_probe = TestProbe::new(spec.system_mut());
  let watcher = spec.system_mut().actor_of(Props::new({
    let probe = result_probe.ref_handle();
    move || UnwatchDriver { probe: probe.clone() }
  }));

  watcher.tell(UnwatchCmd::WatchThenUnwatch(closed_target), spec.test_actor());
  result_probe.expect_msg(&"done_closed");

  watcher.tell(UnwatchCmd::WatchStopUnwatch(live_target.clone()), spec.test_actor());
  result_probe.expect_msg(&"done_stopping");
  let stopped = stop_probe.expect_msg_terminated_within(WAIT_TIMEOUT);
  assert_eq!(stopped.target(), &live_target);

  result_probe.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));
  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));
  suppressed_listener.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));
  spec.terminate();
}

#[test]
fn watching_yourself_does_nothing() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);

  let mut dead_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &dead_listener, EventClass::of::<DeadLetter>());
  let mut suppressed_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &suppressed_listener, EventClass::of::<SuppressedDeadLetter>());

  let mut result_probe = TestProbe::new(spec.system_mut());
  let watcher = spec.system_mut().actor_of(Props::new({
    let probe = result_probe.ref_handle();
    move || SelfWatcher { probe: probe.clone() }
  }));

  watcher.tell("watch_self", spec.test_actor());
  let plain: SelfWatchReport = result_probe.expect_msg_type();
  assert!(plain.returned_self);
  assert!(!plain.is_watching, "context.watch(self) must be a no-op with is_watching(self) == false");

  watcher.tell("watch_self_with", spec.test_actor());
  let custom: SelfWatchReport = result_probe.expect_msg_type();
  assert!(custom.returned_self);
  assert!(!custom.is_watching, "context.watch_with(self, ...) must be a no-op with is_watching(self) == false");

  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));
  suppressed_listener.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));
  spec.terminate();
}

#[test]
fn watching_dead_letters_does_not_answer_with_dwn() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let dead_letters = spec.system().dead_letters();

  let mut dead_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &dead_listener, EventClass::of::<DeadLetter>());
  let mut suppressed_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &suppressed_listener, EventClass::of::<SuppressedDeadLetter>());

  let mut result_probe = TestProbe::new(spec.system_mut());
  let watcher = spec.system_mut().actor_of(Props::new({
    let probe = result_probe.ref_handle();
    move || DeadLettersWatcher { probe: probe.clone() }
  }));

  watcher.tell("watch_dead_letters", spec.test_actor());
  result_probe.expect_msg(&"watched");
  result_probe.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));

  let mut probe_watcher = TestProbe::new(spec.system_mut());
  probe_watcher.watch(&dead_letters);
  probe_watcher.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));

  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));
  suppressed_listener.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));
  spec.terminate();
}

#[test]
fn a_custom_watch_notice_arrives_once_with_watchee_as_sender_and_is_stashable() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let target = spec.system_mut().actor_of(Props::new(|| Passive));
  let mut result_probe = TestProbe::new(spec.system_mut());

  let watcher = spec.system_mut().actor_of(Props::new({
    let target = target.clone();
    let probe = result_probe.ref_handle();
    move || CustomStashWatcher { target: target.clone(), probe: probe.clone(), stashing: true }
  }));

  watcher.tell("watch_with", spec.test_actor());
  result_probe.expect_msg(&"watching");

  spec.system_mut().stop(&target);

  let first: CustomEvent = result_probe.expect_msg_type();
  assert_eq!(first, CustomEvent::Stashed("gone", target.clone()), "custom notice must arrive with sender == watchee");

  watcher.tell("unstash", spec.test_actor());

  let second: CustomEvent = result_probe.expect_msg_type();
  assert_eq!(
    second,
    CustomEvent::Delivered("gone", target),
    "stashing and unstashing a custom watch_with notice must replay the custom notice with sender == watchee"
  );

  result_probe.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));
  spec.terminate();
}

#[test]
fn a_cell_watcher_and_probe_parent_both_receive_terminated_with_parent_name_freed() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);

  // Part 1: cell parent that also watches its named child (T4 order).
  let mut result_probe = TestProbe::new(spec.system_mut());
  let parent = spec.system_mut().actor_of(Props::new({
    let probe = result_probe.ref_handle();
    move || CellParentWatcher { probe: probe.clone(), child: None }
  }));

  parent.tell("spawn_and_watch", spec.test_actor());
  let child: ActorRef = result_probe.expect_msg_type();

  parent.tell("stop_child", spec.test_actor());
  let report: ParentTerminatedReport = result_probe.expect_msg_type();
  assert_eq!(report.target, child);
  assert!(report.existence_confirmed);
  assert!(!report.address_terminated);
  assert!(report.respawned_ok, "child name must already be freed when parent receives Terminated");
  assert!(report.respawned_differs);
  assert_eq!(report.sender, child, "Terminated sender must be the watchee");
  result_probe.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));

  // Part 2: TestProbe parent that also watches its child must not be skipped.
  let mut probe_parent = TestProbe::new(spec.system_mut());
  let probe_child = probe_parent.child_actor_of_named(Props::new(|| Passive), "probe-reusable");
  probe_parent.watch(&probe_child);
  spec.system_mut().stop(&probe_child);

  let terminated = probe_parent.expect_msg_terminated_within(WAIT_TIMEOUT);
  assert_eq!(terminated.target(), &probe_child);
  assert!(terminated.existence_confirmed());
  assert!(!terminated.address_terminated());
  probe_parent.expect_no_message(TestTimeFactor::from_env().dilated(NO_MSG_WINDOW));

  let respawned = probe_parent.child_actor_of_named(Props::new(|| Passive), "probe-reusable");
  assert_ne!(respawned, probe_child);

  spec.terminate();
}
