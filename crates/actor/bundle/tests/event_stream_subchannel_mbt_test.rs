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

//! Replays the named runs of `../kernel/specs/interface/event_stream_subchannel_contract.qnt` on `EventStream`.

use std::collections::{BTreeMap, BTreeSet};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::event::{EventClass, EventStream};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use serde::Deserialize;

use std::mem;
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Deserialize)]
#[serde(tag = "tag")]
enum Subscriber {
  A1,
  A2,
  A3,
  A4,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Outcome {
  Ok,
  Changed { value: bool },
  RejectedNullSubscriber,
}

#[derive(Debug, Deserialize)]
struct Observed {
  outcome: Outcome,
  delivered: BTreeSet<Subscriber>,
}

#[derive(Debug, Deserialize)]
struct Step {
  action: String,
  observed: Observed,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  reject_null_subscriber_test: Vec<Step>,
  reject_null_unsubscriber_test: Vec<Step>,
  subchannel_update_on_unsubscribe_test: Vec<Step>,
  subchannel_update_on_unsubscribe_all_test: Vec<Step>,
  subchannel_unsubscribe_classes_with_trait_test: Vec<Step>,
  subchannel_multi_parent_branch_isolation_test: Vec<Step>,
  bug_accept_null_subscribe_breaks_invariant_test: Vec<Step>,
  bug_accept_null_unsubscribe_breaks_invariant_test: Vec<Step>,
  bug_accept_null_unsubscribe_all_breaks_invariant_test: Vec<Step>,
  bug_unsubscribe_keeps_subclass_breaks_invariant_test: Vec<Step>,
  bug_unsubscribe_keeps_target_breaks_invariant_test: Vec<Step>,
  bug_unsubscribe_removes_other_branch_breaks_invariant_test: Vec<Step>,
  bug_unsubscribe_subclass_removes_super_breaks_invariant_test: Vec<Step>,
  bug_unsubscribe_all_keeps_subclass_breaks_invariant_test: Vec<Step>,
  bug_publish_delivers_stale_breaks_invariant_test: Vec<Step>,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model_outcome: Outcome,
  actual_outcome: Outcome,
  model_delivered: BTreeMap<Subscriber, usize>,
  actual_delivered: BTreeMap<Subscriber, usize>,
}

#[derive(Clone, Copy, Debug)]
struct At;

#[derive(Clone, Copy, Debug)]
struct Bt;

#[derive(Clone, Copy, Debug)]
struct Cc;

#[derive(Clone, Copy, Debug)]
struct CcAtBt;

#[derive(Clone, Copy, Debug)]
enum Channel {
  At,
  Bt,
  Cc,
  CcAtBt,
}

impl Channel {
  fn parse(name: &str) -> Self {
    match name.trim() {
      | "At" => Self::At,
      | "Bt" => Self::Bt,
      | "Cc" => Self::Cc,
      | "CcAtBt" => Self::CcAtBt,
      | other => panic!("unrecognized channel {other}"),
    }
  }

  fn event_class(self) -> EventClass {
    match self {
      | Self::At => EventClass::of::<At>(),
      | Self::Bt => EventClass::of::<Bt>(),
      | Self::Cc => EventClass::of::<Cc>(),
      | Self::CcAtBt => EventClass::of::<CcAtBt>(),
    }
  }
}

fn parse_subscriber(name: &str) -> Subscriber {
  match name.trim() {
    | "A1" => Subscriber::A1,
    | "A2" => Subscriber::A2,
    | "A3" => Subscriber::A3,
    | "A4" => Subscriber::A4,
    | other => panic!("unrecognized subscriber {other}"),
  }
}

fn parse_subscriber_arg(text: &str) -> Option<Subscriber> {
  let trimmed = text.trim();
  if trimmed == "NullSubscriber" {
    return None;
  }
  let inner = trimmed
    .strip_prefix("Present({ who: ")
    .and_then(|rest| rest.strip_suffix(" })"))
    .unwrap_or_else(|| panic!("unrecognized subscriber argument {trimmed}"));
  Some(parse_subscriber(inner))
}

fn split_two_args(inner: &str) -> (&str, &str) {
  let index = inner.rfind(',').unwrap_or_else(|| panic!("expected two arguments in {inner}"));
  (&inner[..index], &inner[index + 1..])
}

fn catch_null_rejection<R>(body: impl FnOnce() -> R) -> Result<R, String> {
  catch_unwind(AssertUnwindSafe(body)).map_err(|payload| {
    payload
      .downcast_ref::<String>()
      .cloned()
      .or_else(|| payload.downcast_ref::<&str>().map(|text| (*text).to_owned()))
      .expect("null rejection panic carries text")
  })
}

fn build_system() -> ActorSystem {
  let dispatchers = Dispatchers::new(vec![DispatcherConfig {
    id: CALLING_THREAD_DISPATCHER_ID.to_owned(),
    kind: DispatcherKind::CallingThread,
  }]);
  let setup = ActorSystemSetup::empty().and(dispatchers);
  ActorSystem::with_setup("eventStreamSubchannel", Arc::new(ChannelBoundary::new()), setup)
}

fn make_receiver(
  system: &mut ActorSystem,
  who: Subscriber,
  seen: &Arc<Mutex<BTreeMap<Subscriber, usize>>>,
) -> ActorRef {
  let name = format!("sub-{who:?}");
  let seen = Arc::clone(seen);
  system.function_ref(&name, move |_: Option<&ActorRef>, _: Message| {
    *seen.lock().unwrap().entry(who).or_insert(0) += 1;
  })
}

fn ref_for(refs: &[ActorRef; 4], who: Subscriber) -> ActorRef {
  match who {
    | Subscriber::A1 => refs[0].clone(),
    | Subscriber::A2 => refs[1].clone(),
    | Subscriber::A3 => refs[2].clone(),
    | Subscriber::A4 => refs[3].clone(),
  }
}

fn execute_subscribe(bus: &EventStream, target: Option<ActorRef>, channel: Channel) -> Outcome {
  match catch_null_rejection(|| bus.subscribe(target, channel.event_class())) {
    | Ok(changed) => Outcome::Changed { value: changed },
    | Err(text) => {
      assert_eq!(text, "subscriber is null");
      Outcome::RejectedNullSubscriber
    },
  }
}

fn execute_unsubscribe(bus: &EventStream, target: Option<ActorRef>, channel: Channel) -> Outcome {
  match catch_null_rejection(|| bus.unsubscribe(target, channel.event_class())) {
    | Ok(changed) => Outcome::Changed { value: changed },
    | Err(text) => {
      assert_eq!(text, "subscriber is null");
      Outcome::RejectedNullSubscriber
    },
  }
}

fn execute_unsubscribe_all(bus: &EventStream, target: Option<ActorRef>) -> Outcome {
  match catch_null_rejection(|| bus.unsubscribe_all(target)) {
    | Ok(()) => Outcome::Ok,
    | Err(text) => {
      assert_eq!(text, "subscriber is null");
      Outcome::RejectedNullSubscriber
    },
  }
}

fn execute_publish(bus: &EventStream, channel: Channel) -> Outcome {
  match channel {
    | Channel::At => bus.publish(At),
    | Channel::Bt => bus.publish(Bt),
    | Channel::Cc => bus.publish(Cc),
    | Channel::CcAtBt => bus.publish(CcAtBt),
  }
  Outcome::Ok
}

fn execute_action(bus: &EventStream, refs: &[ActorRef; 4], action: &str) -> Outcome {
  if action == "init" {
    return Outcome::Ok;
  }
  if let Some(inner) = action.strip_prefix("subscribe(").and_then(|s| s.strip_suffix(')')) {
    let (arg_str, ch_str) = split_two_args(inner);
    let target = parse_subscriber_arg(arg_str).map(|who| ref_for(refs, who));
    return execute_subscribe(bus, target, Channel::parse(ch_str));
  }
  if let Some(inner) = action.strip_prefix("bugAcceptNullSubscribe(").and_then(|s| s.strip_suffix(')')) {
    return execute_subscribe(bus, None, Channel::parse(inner));
  }
  if let Some(inner) = action.strip_prefix("unsubscribe(").and_then(|s| s.strip_suffix(')')) {
    let (arg_str, ch_str) = split_two_args(inner);
    let target = parse_subscriber_arg(arg_str).map(|who| ref_for(refs, who));
    return execute_unsubscribe(bus, target, Channel::parse(ch_str));
  }
  if let Some(inner) = action.strip_prefix("bugAcceptNullUnsubscribe(").and_then(|s| s.strip_suffix(')')) {
    return execute_unsubscribe(bus, None, Channel::parse(inner));
  }
  if let Some(inner) = action
    .strip_prefix("bugUnsubscribeKeepsSubclass(")
    .or_else(|| action.strip_prefix("bugUnsubscribeKeepsTarget("))
    .or_else(|| action.strip_prefix("bugUnsubscribeRemovesOtherBranch("))
    .and_then(|s| s.strip_suffix(')'))
  {
    let (who_str, ch_str) = split_two_args(inner);
    let target = Some(ref_for(refs, parse_subscriber(who_str)));
    return execute_unsubscribe(bus, target, Channel::parse(ch_str));
  }
  if let Some(inner) = action.strip_prefix("bugUnsubscribeSubclassRemovesSuper(").and_then(|s| s.strip_suffix(')')) {
    let target = Some(ref_for(refs, parse_subscriber(inner)));
    return execute_unsubscribe(bus, target, Channel::CcAtBt);
  }
  if let Some(inner) = action.strip_prefix("unsubscribeAll(").and_then(|s| s.strip_suffix(')')) {
    let target = parse_subscriber_arg(inner).map(|who| ref_for(refs, who));
    return execute_unsubscribe_all(bus, target);
  }
  if action == "bugAcceptNullUnsubscribeAll" {
    return execute_unsubscribe_all(bus, None);
  }
  if let Some(inner) = action.strip_prefix("bugUnsubscribeAllKeepsSubclass(").and_then(|s| s.strip_suffix(')')) {
    let target = Some(ref_for(refs, parse_subscriber(inner)));
    return execute_unsubscribe_all(bus, target);
  }
  if let Some(inner) = action.strip_prefix("publish(").and_then(|s| s.strip_suffix(')')) {
    return execute_publish(bus, Channel::parse(inner));
  }
  if let Some(inner) = action.strip_prefix("bugPublishDeliversStale(").and_then(|s| s.strip_suffix(')')) {
    let (ch_str, _) = split_two_args(inner);
    return execute_publish(bus, Channel::parse(ch_str));
  }
  panic!("unrecognized action {action}");
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  let mut system = build_system();
  let bus = EventStream::new(system.downgrade(), false);
  bus.declare_subclass::<CcAtBt, Cc>();
  bus.declare_subclass::<CcAtBt, At>();
  bus.declare_subclass::<CcAtBt, Bt>();

  let seen = Arc::new(Mutex::new(BTreeMap::new()));
  let refs = [
    make_receiver(&mut system, Subscriber::A1, &seen),
    make_receiver(&mut system, Subscriber::A2, &seen),
    make_receiver(&mut system, Subscriber::A3, &seen),
    make_receiver(&mut system, Subscriber::A4, &seen),
  ];

  for step in steps {
    let actual_outcome = execute_action(&bus, &refs, &step.action);
    system.run_until_idle();
    let actual_delivered = mem::take(&mut *seen.lock().unwrap());
    let model_delivered: BTreeMap<Subscriber, usize> =
      step.observed.delivered.iter().map(|&subscriber| (subscriber, 1)).collect();
    if actual_outcome != step.observed.outcome || actual_delivered != model_delivered {
      return Err(Difference {
        action: step.action.clone(),
        model_outcome: step.observed.outcome,
        actual_outcome,
        model_delivered,
        actual_delivered,
      });
    }
  }
  Ok(())
}

#[test]
fn event_stream_subchannel_replays_positive_runs() {
  let traces: Traces = itf::from_str(include_str!("event_stream_subchannel_traces.json")).unwrap();
  for trace in [
    traces.reject_null_subscriber_test,
    traces.reject_null_unsubscriber_test,
    traces.subchannel_update_on_unsubscribe_test,
    traces.subchannel_update_on_unsubscribe_all_test,
    traces.subchannel_unsubscribe_classes_with_trait_test,
    traces.subchannel_multi_parent_branch_isolation_test,
  ] {
    assert!(!trace.is_empty());
    replay(&trace).unwrap();
  }
}

#[test]
fn event_stream_subchannel_rejects_accept_null_subscribe() {
  let traces: Traces =
    itf::from_str(include_str!("event_stream_subchannel_accept_null_subscribe_traces.json")).unwrap();
  let diff = replay(&traces.bug_accept_null_subscribe_breaks_invariant_test).unwrap_err();
  assert_eq!(diff.action, "bugAcceptNullSubscribe(Cc)");
  assert_eq!(diff.model_outcome, Outcome::Changed { value: false });
  assert_eq!(diff.actual_outcome, Outcome::RejectedNullSubscriber);
}

#[test]
fn event_stream_subchannel_rejects_accept_null_unsubscribe() {
  let traces: Traces =
    itf::from_str(include_str!("event_stream_subchannel_accept_null_unsubscribe_traces.json")).unwrap();
  let diff = replay(&traces.bug_accept_null_unsubscribe_breaks_invariant_test).unwrap_err();
  assert_eq!(diff.action, "bugAcceptNullUnsubscribe(Cc)");
  assert_eq!(diff.model_outcome, Outcome::Changed { value: false });
  assert_eq!(diff.actual_outcome, Outcome::RejectedNullSubscriber);
}

#[test]
fn event_stream_subchannel_rejects_accept_null_unsubscribe_all() {
  let traces: Traces =
    itf::from_str(include_str!("event_stream_subchannel_accept_null_unsubscribe_all_traces.json")).unwrap();
  let diff = replay(&traces.bug_accept_null_unsubscribe_all_breaks_invariant_test).unwrap_err();
  assert_eq!(diff.action, "bugAcceptNullUnsubscribeAll");
  assert_eq!(diff.model_outcome, Outcome::Ok);
  assert_eq!(diff.actual_outcome, Outcome::RejectedNullSubscriber);
}

#[test]
fn event_stream_subchannel_rejects_unsubscribe_keeps_subclass() {
  let traces: Traces =
    itf::from_str(include_str!("event_stream_subchannel_unsubscribe_keeps_subclass_traces.json")).unwrap();
  let diff = replay(&traces.bug_unsubscribe_keeps_subclass_breaks_invariant_test).unwrap_err();
  assert_eq!(diff.action, "publish(CcAtBt)");
  assert_eq!(diff.model_delivered, BTreeMap::from([(Subscriber::A3, 1)]));
  assert!(diff.actual_delivered.is_empty());
}

#[test]
fn event_stream_subchannel_rejects_unsubscribe_keeps_target() {
  let traces: Traces =
    itf::from_str(include_str!("event_stream_subchannel_unsubscribe_keeps_target_traces.json")).unwrap();
  let diff = replay(&traces.bug_unsubscribe_keeps_target_breaks_invariant_test).unwrap_err();
  assert_eq!(diff.action, "publish(At)");
  assert_eq!(diff.model_delivered, BTreeMap::from([(Subscriber::A1, 1)]));
  assert!(diff.actual_delivered.is_empty());
}

#[test]
fn event_stream_subchannel_rejects_unsubscribe_removes_other_branch() {
  let traces: Traces =
    itf::from_str(include_str!("event_stream_subchannel_unsubscribe_removes_other_branch_traces.json")).unwrap();
  let diff = replay(&traces.bug_unsubscribe_removes_other_branch_breaks_invariant_test).unwrap_err();
  assert_eq!(diff.action, "publish(CcAtBt)");
  assert!(diff.model_delivered.is_empty());
  assert_eq!(diff.actual_delivered, BTreeMap::from([(Subscriber::A2, 1)]));
}

#[test]
fn event_stream_subchannel_rejects_unsubscribe_subclass_removes_super() {
  let traces: Traces =
    itf::from_str(include_str!("event_stream_subchannel_unsubscribe_subclass_removes_super_traces.json")).unwrap();
  let diff = replay(&traces.bug_unsubscribe_subclass_removes_super_breaks_invariant_test).unwrap_err();
  assert_eq!(diff.action, "publish(Cc)");
  assert!(diff.model_delivered.is_empty());
  assert_eq!(diff.actual_delivered, BTreeMap::from([(Subscriber::A3, 1)]));
}

#[test]
fn event_stream_subchannel_rejects_unsubscribe_all_keeps_subclass() {
  let traces: Traces =
    itf::from_str(include_str!("event_stream_subchannel_unsubscribe_all_keeps_subclass_traces.json")).unwrap();
  let diff = replay(&traces.bug_unsubscribe_all_keeps_subclass_breaks_invariant_test).unwrap_err();
  assert_eq!(diff.action, "publish(CcAtBt)");
  assert_eq!(diff.model_delivered, BTreeMap::from([(Subscriber::A3, 1)]));
  assert!(diff.actual_delivered.is_empty());
}

#[test]
fn event_stream_subchannel_rejects_publish_delivers_stale() {
  let traces: Traces =
    itf::from_str(include_str!("event_stream_subchannel_publish_delivers_stale_traces.json")).unwrap();
  let diff = replay(&traces.bug_publish_delivers_stale_breaks_invariant_test).unwrap_err();
  assert_eq!(diff.action, "bugPublishDeliversStale(At, A3)");
  assert_eq!(diff.model_delivered, BTreeMap::from([(Subscriber::A1, 1), (Subscriber::A3, 1)]));
  assert_eq!(diff.actual_delivered, BTreeMap::from([(Subscriber::A1, 1)]));
}

#[derive(Clone, Copy, Debug)]
struct LateParent;

#[derive(Clone, Copy, Debug)]
struct LateChild;

#[derive(Clone, Copy, Debug)]
struct DiamondM;

#[derive(Clone, Copy, Debug)]
struct DiamondD;

#[test]
fn event_stream_unsubscribe_any_clears_child_after_late_parent_declaration() {
  let mut system = build_system();
  let bus = EventStream::new(system.downgrade(), false);
  let seen = Arc::new(Mutex::new(BTreeMap::new()));
  let sub = make_receiver(&mut system, Subscriber::A1, &seen);

  assert!(bus.subscribe(Some(sub.clone()), EventClass::any()));
  bus.publish(LateChild);
  system.run_until_idle();
  assert_eq!(std::mem::take(&mut *seen.lock().unwrap()), BTreeMap::from([(Subscriber::A1, 1)]));

  bus.declare_subclass::<LateChild, LateParent>();
  assert!(bus.unsubscribe(Some(sub), EventClass::any()));

  bus.publish(LateChild);
  system.run_until_idle();
  assert!(std::mem::take(&mut *seen.lock().unwrap()).is_empty());
}

#[test]
fn event_stream_diamond_confluence_preserves_descendant_via_remaining_branch() {
  let mut system = build_system();
  let bus = EventStream::new(system.downgrade(), false);
  bus.declare_subclass::<DiamondM, At>();
  bus.declare_subclass::<DiamondM, Bt>();
  bus.declare_subclass::<DiamondD, DiamondM>();

  let seen = Arc::new(Mutex::new(BTreeMap::new()));
  let sub_keep = make_receiver(&mut system, Subscriber::A1, &seen);
  let sub_removed_leaf = make_receiver(&mut system, Subscriber::A2, &seen);

  assert!(bus.subscribe(Some(sub_keep.clone()), EventClass::of::<At>()));
  assert!(bus.subscribe(Some(sub_keep.clone()), EventClass::of::<Bt>()));
  assert!(bus.subscribe(Some(sub_removed_leaf.clone()), EventClass::of::<At>()));
  assert!(bus.subscribe(Some(sub_removed_leaf.clone()), EventClass::of::<Bt>()));
  assert!(bus.unsubscribe(Some(sub_removed_leaf.clone()), EventClass::of::<DiamondD>()));

  assert!(bus.unsubscribe(Some(sub_keep.clone()), EventClass::of::<At>()));
  assert!(bus.unsubscribe(Some(sub_removed_leaf.clone()), EventClass::of::<At>()));

  bus.publish(DiamondM);
  system.run_until_idle();
  assert_eq!(std::mem::take(&mut *seen.lock().unwrap()), BTreeMap::from([(Subscriber::A1, 1), (Subscriber::A2, 1)]));

  bus.publish(DiamondD);
  system.run_until_idle();
  assert_eq!(std::mem::take(&mut *seen.lock().unwrap()), BTreeMap::from([(Subscriber::A1, 1)]));

  assert!(bus.unsubscribe(Some(sub_keep), EventClass::of::<Bt>()));
  assert!(bus.unsubscribe(Some(sub_removed_leaf), EventClass::of::<Bt>()));
  bus.publish(DiamondD);
  system.run_until_idle();
  assert!(std::mem::take(&mut *seen.lock().unwrap()).is_empty());
}

#[test]
fn event_stream_self_subclass_declaration_preserves_any_delivery() {
  let mut system = build_system();
  let bus = EventStream::new(system.downgrade(), false);
  let seen = Arc::new(Mutex::new(BTreeMap::new()));
  let sub = make_receiver(&mut system, Subscriber::A1, &seen);

  assert!(bus.subscribe(Some(sub), EventClass::any()));
  bus.publish(LateChild);
  system.run_until_idle();
  assert_eq!(std::mem::take(&mut *seen.lock().unwrap()), BTreeMap::from([(Subscriber::A1, 1)]));

  bus.declare_subclass::<LateChild, LateChild>();
  bus.publish(LateChild);
  system.run_until_idle();
  assert_eq!(std::mem::take(&mut *seen.lock().unwrap()), BTreeMap::from([(Subscriber::A1, 1)]));
}

#[test]
fn event_stream_late_parent_declaration_propagates_removed_any_branch_to_descendants() {
  let mut system = build_system();
  let bus = EventStream::new(system.downgrade(), false);
  let seen = Arc::new(Mutex::new(BTreeMap::new()));
  let sub = make_receiver(&mut system, Subscriber::A1, &seen);

  assert!(bus.subscribe(Some(sub.clone()), EventClass::any()));
  assert!(bus.unsubscribe(Some(sub), EventClass::of::<LateParent>()));
  bus.declare_subclass::<DiamondD, LateChild>();
  bus.declare_subclass::<LateChild, LateParent>();

  bus.publish(LateChild);
  bus.publish(DiamondD);
  system.run_until_idle();
  assert!(std::mem::take(&mut *seen.lock().unwrap()).is_empty());
}
