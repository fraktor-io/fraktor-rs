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

// Regression tests for #400: Pekko v2.0.0 (SHA 879512455865e4a81433c8c96fd11c2b95c5bd7d)
// `Actor.preRestart` (`actor/src/main/scala/org/apache/pekko/actor/Actor.scala:627-633`)
// unwatches every child before stopping it, then calls `postStop()`.
//
// All cases avoid time-based waits and use the `post_restart` self-message
// bounce (`PingMyself` -> `RestartedSafely`) plus `run_until_idle()` so any
// `Terminated` or `watch_with` message enqueued during restart is observed
// deterministically.

use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Terminated};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

use fraktor_actor_kernel::kernel::actor::supervision;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SPEC_SYSTEM_NAME: &str = "PreRestartUnwatchSpec";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TriggerRestart;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PingMyself;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RestartedSafely;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CustomChildStopped;

struct WatchTarget(ActorRef);

struct TrackedChild {
  post_stop_count: Arc<AtomicUsize>,
}

impl Actor for TrackedChild {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.post_stop_count.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

struct PassiveActor;

impl Actor for PassiveActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct ThirdPartyWatcher {
  received: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for ThirdPartyWatcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(WatchTarget(target)) = message.downcast_ref::<WatchTarget>() {
      let _ = context.watch(target)?;
      return Ok(());
    }
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.received.lock().expect("third-party terminated log is not poisoned").push(terminated.target().clone());
    };
    Ok(())
  }
}

fn spawn_tracked_child(context: &mut ActorContext<'_>, name: &str, post_stop_count: &Arc<AtomicUsize>) -> ActorRef {
  let counter = Arc::clone(post_stop_count);
  match context.actor_of(Props::new(move || TrackedChild { post_stop_count: Arc::clone(&counter) }), name) {
    | Ok(child) => child,
    | Err(error) => panic!("failed to start child {name}: {error}"),
  }
}

struct MultiChildDefaultPreRestartParent {
  probe: ActorRef,
  children_log: Arc<Mutex<Vec<ActorRef>>>,
  terminated_log: Arc<Mutex<Vec<ActorRef>>>,
  child_post_stop_count: Arc<AtomicUsize>,
  parent_post_stop_count: Arc<AtomicUsize>,
}

impl Actor for MultiChildDefaultPreRestartParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<TriggerRestart>().is_none(), "trigger default pre_restart");
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.terminated_log.lock().expect("terminated log is not poisoned").push(terminated.target().clone());
      return Ok(());
    }
    if message.downcast_ref::<PingMyself>().is_some() {
      let self_ref = context.self_ref();
      context.tell(&self_ref, RestartedSafely);
      return Ok(());
    }
    if message.downcast_ref::<RestartedSafely>().is_some() {
      let probe = self.probe.clone();
      context.tell(&probe, RestartedSafely);
    };
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let mut children = self.children_log.lock().expect("children log is not poisoned");
    for name in ["child-1", "child-2"] {
      let child = spawn_tracked_child(context, name, &self.child_post_stop_count);
      let _ = context.watch(&child)?;
      children.push(child);
    }
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.parent_post_stop_count.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    let self_ref = context.self_ref();
    context.tell(&self_ref, PingMyself);
    Ok(())
  }
}

struct WatchWithDefaultPreRestartParent {
  probe: ActorRef,
  child_slot: Arc<Mutex<Option<ActorRef>>>,
  custom_terminated_count: Arc<AtomicUsize>,
  child_post_stop_count: Arc<AtomicUsize>,
}

impl Actor for WatchWithDefaultPreRestartParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<TriggerRestart>().is_none(), "trigger default pre_restart with watch_with");
    if message.downcast_ref::<CustomChildStopped>().is_some() {
      self.custom_terminated_count.fetch_add(1, Ordering::SeqCst);
      return Ok(());
    }
    if message.downcast_ref::<PingMyself>().is_some() {
      let self_ref = context.self_ref();
      context.tell(&self_ref, RestartedSafely);
      return Ok(());
    }
    if message.downcast_ref::<RestartedSafely>().is_some() {
      let probe = self.probe.clone();
      context.tell(&probe, RestartedSafely);
    };
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child = spawn_tracked_child(context, "watch-with-child", &self.child_post_stop_count);
    let _ = context.watch_with(&child, CustomChildStopped)?;
    *self.child_slot.lock().expect("child slot is not poisoned") = Some(child);
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    let self_ref = context.self_ref();
    context.tell(&self_ref, PingMyself);
    Ok(())
  }
}

struct SharedChildDefaultPreRestartParent {
  probe: ActorRef,
  child_slot: Arc<Mutex<Option<ActorRef>>>,
  child_post_stop_count: Arc<AtomicUsize>,
}

impl Actor for SharedChildDefaultPreRestartParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<TriggerRestart>().is_none(), "trigger default pre_restart with third-party watcher");
    if message.downcast_ref::<PingMyself>().is_some() {
      let self_ref = context.self_ref();
      context.tell(&self_ref, RestartedSafely);
      return Ok(());
    }
    if message.downcast_ref::<RestartedSafely>().is_some() {
      let probe = self.probe.clone();
      context.tell(&probe, RestartedSafely);
    };
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child = spawn_tracked_child(context, "shared-child", &self.child_post_stop_count);
    let _ = context.watch(&child)?;
    *self.child_slot.lock().expect("child slot is not poisoned") = Some(child);
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    let self_ref = context.self_ref();
    context.tell(&self_ref, PingMyself);
    Ok(())
  }
}

struct NonChildWatchParent {
  probe: ActorRef,
  outsider: ActorRef,
  outsider_terminated_count: Arc<AtomicUsize>,
  child_post_stop_count: Arc<AtomicUsize>,
}

impl Actor for NonChildWatchParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<TriggerRestart>().is_none(), "trigger default pre_restart while watching non-child");
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      if terminated.target() == &self.outsider {
        self.outsider_terminated_count.fetch_add(1, Ordering::SeqCst);
      }
      return Ok(());
    }
    if message.downcast_ref::<PingMyself>().is_some() {
      let self_ref = context.self_ref();
      context.tell(&self_ref, RestartedSafely);
      return Ok(());
    }
    if message.downcast_ref::<RestartedSafely>().is_some() {
      let probe = self.probe.clone();
      context.tell(&probe, RestartedSafely);
    };
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child = spawn_tracked_child(context, "child", &self.child_post_stop_count);
    let _ = context.watch(&child)?;
    let _ = context.watch(&self.outsider)?;
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    let self_ref = context.self_ref();
    context.tell(&self_ref, PingMyself);
    Ok(())
  }
}

struct OverriddenPreRestartWithoutUnwatchParent {
  probe: ActorRef,
  child: Option<ActorRef>,
  child_slot: Arc<Mutex<Option<ActorRef>>>,
  terminated_log: Arc<Mutex<Vec<ActorRef>>>,
  child_post_stop_count: Arc<AtomicUsize>,
}

impl Actor for OverriddenPreRestartWithoutUnwatchParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<TriggerRestart>().is_none(), "trigger overridden pre_restart without unwatch");
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.terminated_log.lock().expect("terminated log is not poisoned").push(terminated.target().clone());
      return Ok(());
    }
    if message.downcast_ref::<PingMyself>().is_some() {
      let self_ref = context.self_ref();
      context.tell(&self_ref, RestartedSafely);
      return Ok(());
    }
    if message.downcast_ref::<RestartedSafely>().is_some() {
      let probe = self.probe.clone();
      context.tell(&probe, RestartedSafely);
    };
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child = spawn_tracked_child(context, "overridden-child", &self.child_post_stop_count);
    let _ = context.watch(&child)?;
    *self.child_slot.lock().expect("child slot is not poisoned") = Some(child.clone());
    self.child = Some(child);
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    if let Some(child) = self.child.take() {
      context.stop(&child);
    }
    self.post_stop_with_context(context)?;
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    let self_ref = context.self_ref();
    context.tell(&self_ref, PingMyself);
    Ok(())
  }
}

// Test 1 (RED before #400 fix): default pre_restart unwatches all watched children
// before stopping them, so the restarted parent receives no Terminated for them.
#[test]
fn default_pre_restart_unwatches_watched_child_so_restarted_parent_receives_no_terminated() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::with_name(spec.system_mut(), "probe-default-unwatch");
  let probe_ref = probe.ref_handle();
  let children_log = Arc::new(Mutex::new(Vec::new()));
  let terminated_log = Arc::new(Mutex::new(Vec::new()));
  let child_post_stop_count = Arc::new(AtomicUsize::new(0));
  let parent_post_stop_count = Arc::new(AtomicUsize::new(0));

  let parent = spec.system_mut().actor_of(Props::new({
    let probe = probe_ref.clone();
    let children_log = Arc::clone(&children_log);
    let terminated_log = Arc::clone(&terminated_log);
    let child_post_stop_count = Arc::clone(&child_post_stop_count);
    let parent_post_stop_count = Arc::clone(&parent_post_stop_count);
    move || MultiChildDefaultPreRestartParent {
      probe: probe.clone(),
      children_log: Arc::clone(&children_log),
      terminated_log: Arc::clone(&terminated_log),
      child_post_stop_count: Arc::clone(&child_post_stop_count),
      parent_post_stop_count: Arc::clone(&parent_post_stop_count),
    }
  }));

  parent.tell(TriggerRestart, probe_ref);
  probe.expect_msg_type::<RestartedSafely>();
  spec.system_mut().run_until_idle();

  let children = children_log.lock().expect("children log is not poisoned").clone();
  assert_eq!(children.len(), 2, "pre_start must have created two watched children");
  for child in &children {
    assert!(spec.system().is_actor_terminated(child), "old child {child:?} stopped by pre_restart must be terminated");
  }
  assert_eq!(
    child_post_stop_count.load(Ordering::SeqCst),
    2,
    "post_stop must run once for each child stopped by default pre_restart"
  );
  assert_eq!(parent_post_stop_count.load(Ordering::SeqCst), 1, "default pre_restart must still call parent post_stop");
  let received = terminated_log.lock().expect("terminated log is not poisoned").clone();
  assert!(
    received.is_empty(),
    "restarted parent must not receive Terminated for children stopped by default pre_restart, got: {received:?}"
  );

  spec.terminate();
}

// Test 2 (RED before #400 fix): default pre_restart unwatches children watched via
// watch_with so the custom termination message does not arrive after restart.
#[test]
fn default_pre_restart_unwatches_watch_with_child() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::with_name(spec.system_mut(), "probe-watch-with");
  let probe_ref = probe.ref_handle();
  let child_slot = Arc::new(Mutex::new(None));
  let custom_terminated_count = Arc::new(AtomicUsize::new(0));
  let child_post_stop_count = Arc::new(AtomicUsize::new(0));

  let parent = spec.system_mut().actor_of(Props::new({
    let probe = probe_ref.clone();
    let child_slot = Arc::clone(&child_slot);
    let custom_terminated_count = Arc::clone(&custom_terminated_count);
    let child_post_stop_count = Arc::clone(&child_post_stop_count);
    move || WatchWithDefaultPreRestartParent {
      probe: probe.clone(),
      child_slot: Arc::clone(&child_slot),
      custom_terminated_count: Arc::clone(&custom_terminated_count),
      child_post_stop_count: Arc::clone(&child_post_stop_count),
    }
  }));

  parent.tell(TriggerRestart, probe_ref);
  probe.expect_msg_type::<RestartedSafely>();
  spec.system_mut().run_until_idle();

  let child = child_slot.lock().expect("child slot is not poisoned").clone().expect("pre_start created the child");
  assert!(spec.system().is_actor_terminated(&child), "child stopped by default pre_restart must be terminated");
  assert_eq!(child_post_stop_count.load(Ordering::SeqCst), 1, "child post_stop must run once");
  assert_eq!(
    custom_terminated_count.load(Ordering::SeqCst),
    0,
    "restarted parent must not receive the custom watch_with message for a child stopped by default pre_restart"
  );

  spec.terminate();
}

// Test 3 (GREEN guard): unwatching in the parent's default pre_restart must not
// remove a third-party watcher's subscription on the same child.
#[test]
fn default_pre_restart_still_notifies_third_party_watcher_of_stopped_child() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::with_name(spec.system_mut(), "probe-third-party");
  let probe_ref = probe.ref_handle();
  let child_slot = Arc::new(Mutex::new(None));
  let child_post_stop_count = Arc::new(AtomicUsize::new(0));
  let third_party_received = Arc::new(Mutex::new(Vec::new()));

  let parent = spec.system_mut().actor_of(Props::new({
    let probe = probe_ref.clone();
    let child_slot = Arc::clone(&child_slot);
    let child_post_stop_count = Arc::clone(&child_post_stop_count);
    move || SharedChildDefaultPreRestartParent {
      probe: probe.clone(),
      child_slot: Arc::clone(&child_slot),
      child_post_stop_count: Arc::clone(&child_post_stop_count),
    }
  }));
  let third_party = spec.system_mut().actor_of(Props::new({
    let received = Arc::clone(&third_party_received);
    move || ThirdPartyWatcher { received: Arc::clone(&received) }
  }));

  spec.system_mut().run_until_idle();
  let child = child_slot.lock().expect("child slot is not poisoned").clone().expect("pre_start created the child");
  third_party.tell(WatchTarget(child.clone()), probe_ref.clone());
  spec.system_mut().run_until_idle();

  parent.tell(TriggerRestart, probe_ref);
  probe.expect_msg_type::<RestartedSafely>();
  spec.system_mut().run_until_idle();

  assert!(spec.system().is_actor_terminated(&child), "child stopped by default pre_restart must be terminated");
  assert_eq!(child_post_stop_count.load(Ordering::SeqCst), 1, "child post_stop must run once");
  let received = third_party_received.lock().expect("third-party terminated log is not poisoned").clone();
  assert_eq!(
    received,
    vec![child],
    "third-party watcher must still receive Terminated exactly once when parent restarts"
  );

  spec.terminate();
}

// Test 4 (GREEN guard): default pre_restart unwatches only children, keeping watches
// on non-child actors active after restart.
#[test]
fn default_pre_restart_keeps_watch_on_non_child_actor() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::with_name(spec.system_mut(), "probe-non-child");
  let probe_ref = probe.ref_handle();
  let outsider = spec.system_mut().actor_of(Props::new(|| PassiveActor));
  let outsider_terminated_count = Arc::new(AtomicUsize::new(0));
  let child_post_stop_count = Arc::new(AtomicUsize::new(0));

  let parent = spec.system_mut().actor_of(Props::new({
    let probe = probe_ref.clone();
    let outsider = outsider.clone();
    let outsider_terminated_count = Arc::clone(&outsider_terminated_count);
    let child_post_stop_count = Arc::clone(&child_post_stop_count);
    move || NonChildWatchParent {
      probe: probe.clone(),
      outsider: outsider.clone(),
      outsider_terminated_count: Arc::clone(&outsider_terminated_count),
      child_post_stop_count: Arc::clone(&child_post_stop_count),
    }
  }));

  parent.tell(TriggerRestart, probe_ref);
  probe.expect_msg_type::<RestartedSafely>();
  spec.system_mut().run_until_idle();

  assert_eq!(child_post_stop_count.load(Ordering::SeqCst), 1, "child must have stopped during restart");
  assert_eq!(
    outsider_terminated_count.load(Ordering::SeqCst),
    0,
    "outsider is still alive immediately after parent restart"
  );

  spec.system_mut().stop(&outsider);
  spec.system_mut().run_until_idle();

  assert!(spec.system().is_actor_terminated(&outsider), "outsider must be terminated after stop");
  assert_eq!(
    outsider_terminated_count.load(Ordering::SeqCst),
    1,
    "parent must still receive Terminated for a watched non-child actor after default pre_restart"
  );

  spec.terminate();
}

// Test 5 (GREEN guard): an actor that overrides pre_restart to stop a watched child
// without unwatching it still receives Terminated after restart.
#[test]
fn overridden_pre_restart_stopping_child_without_unwatch_delivers_terminated_after_restart() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::with_name(spec.system_mut(), "probe-override");
  let probe_ref = probe.ref_handle();
  let child_slot = Arc::new(Mutex::new(None));
  let terminated_log = Arc::new(Mutex::new(Vec::new()));
  let child_post_stop_count = Arc::new(AtomicUsize::new(0));

  let parent = spec.system_mut().actor_of(Props::new({
    let probe = probe_ref.clone();
    let child_slot = Arc::clone(&child_slot);
    let terminated_log = Arc::clone(&terminated_log);
    let child_post_stop_count = Arc::clone(&child_post_stop_count);
    move || OverriddenPreRestartWithoutUnwatchParent {
      probe: probe.clone(),
      child: None,
      child_slot: Arc::clone(&child_slot),
      terminated_log: Arc::clone(&terminated_log),
      child_post_stop_count: Arc::clone(&child_post_stop_count),
    }
  }));

  parent.tell(TriggerRestart, probe_ref);
  probe.expect_msg_type::<RestartedSafely>();
  spec.system_mut().run_until_idle();

  let child = child_slot.lock().expect("child slot is not poisoned").clone().expect("pre_start created the child");
  assert!(spec.system().is_actor_terminated(&child), "child stopped by overridden pre_restart must be terminated");
  assert_eq!(child_post_stop_count.load(Ordering::SeqCst), 1, "child post_stop must run once");
  let received = terminated_log.lock().expect("terminated log is not poisoned").clone();
  assert_eq!(
    received,
    vec![child],
    "parent overriding pre_restart without unwatch must still receive Terminated for the stopped child"
  );

  spec.terminate();
}
