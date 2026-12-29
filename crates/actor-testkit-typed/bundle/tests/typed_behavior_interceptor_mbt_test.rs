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

//! 1:1 Quint model-based test replay for
//! `crates/actor-typed/kernel/specs/interface/typed_behavior_interceptor_contract.qnt`.

use std::{
  any::Any,
  collections::BTreeMap,
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicI64, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  behavior::{Behavior, BehaviorInterceptor, Behaviors, MessageTransformer, PartialReceive, ReceiveTarget, Signal},
  context::ActorContext,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, behavior_test_kit::BehaviorTestKit, logging_test_kit::LoggingTestKit,
};
use serde::Deserialize;

#[derive(Deserialize)]
struct BigInt {
  #[serde(rename = "#bigint")]
  value: String,
}

impl BigInt {
  fn as_i64(&self) -> i64 {
    self.value.parse().expect("valid Quint bigint")
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct State {
  action: String,
  alive: bool,
  conflict_panicked: bool,
  transform_depth: BigInt,
  transformed_count: BigInt,
  bypassed_count: BigInt,
  unhandled_count: BigInt,
  delivered_count: BigInt,
  signal_count: BigInt,
  last_outcome: String,
  monitor_events: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct OuterMsg {
  matched: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum InnerMsg {
  DirectBypass,
}

#[derive(Debug, PartialEq, Eq)]
struct ReplayMismatch {
  trace: String,
  step: usize,
  action: String,
  field: &'static str,
  actual: String,
  expected: String,
}

/// Transparent heterogeneous interceptor bridging `OuterMsg` to
/// `Box<dyn Any + Send>` so that `OuterMsg` goes through the outer
/// `transform_messages` while `InnerMsg::DirectBypass` bypasses both
/// interceptors straight into the inner `Box<dyn Any + Send>` handler.
struct ForwardToAnyInterceptor;

impl BehaviorInterceptor<OuterMsg, Box<dyn Any + Send>> for ForwardToAnyInterceptor {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<OuterMsg>,
    message: OuterMsg,
    target: &ReceiveTarget<'_, Box<dyn Any + Send>>,
  ) -> Result<PartialReceive<Box<dyn Any + Send>>, ActorError> {
    target.apply(ctx, Box::new(message))
  }
}

struct ReplayHarness {
  kit: BehaviorTestKit<OuterMsg>,
  primary_transformer: MessageTransformer<OuterMsg, OuterMsg>,
  transformed_count: Arc<AtomicI64>,
  bypassed_count: Arc<AtomicI64>,
  delivered_count: Arc<AtomicI64>,
  signal_count: Arc<AtomicI64>,
  unhandled_count: i64,
  alive: bool,
  conflict_panicked: bool,
  last_outcome: String,
  monitor_events: Vec<String>,
}

impl ReplayHarness {
  fn new() -> Self {
    let transformed_count = Arc::new(AtomicI64::new(0));
    let bypassed_count = Arc::new(AtomicI64::new(0));
    let delivered_count = Arc::new(AtomicI64::new(0));
    let signal_count = Arc::new(AtomicI64::new(0));

    let counter = Arc::clone(&transformed_count);
    let primary_transformer = MessageTransformer::new(move |msg: OuterMsg| {
      if msg.matched {
        counter.fetch_add(1, Ordering::SeqCst);
        Some(msg)
      } else {
        None
      }
    });

    let inner = Self::build_inner(Arc::clone(&delivered_count), Arc::clone(&bypassed_count), Arc::clone(&signal_count));
    let bridged = Behaviors::intercept(|| ForwardToAnyInterceptor, inner);
    let behavior = bridged.transform_messages(&primary_transformer);

    Self {
      kit: BehaviorTestKit::new(behavior),
      primary_transformer,
      transformed_count,
      bypassed_count,
      delivered_count,
      signal_count,
      unhandled_count: 0,
      alive: true,
      conflict_panicked: false,
      last_outcome: String::from("Started"),
      monitor_events: Vec::new(),
    }
  }

  fn build_inner(
    delivered_count: Arc<AtomicI64>,
    bypassed_count: Arc<AtomicI64>,
    signal_count: Arc<AtomicI64>,
  ) -> Behavior<Box<dyn Any + Send>> {
    Behaviors::receive_with_signal(
      move |_ctx, msg: Box<dyn Any + Send>| {
        delivered_count.fetch_add(1, Ordering::SeqCst);
        if msg.downcast_ref::<InnerMsg>() == Some(&InnerMsg::DirectBypass) {
          bypassed_count.fetch_add(1, Ordering::SeqCst);
        }
        Behaviors::same()
      },
      move |_ctx, _signal: &Signal| {
        signal_count.fetch_add(1, Ordering::SeqCst);
        Behaviors::same()
      },
    )
  }

  fn observed_transform_depth(&self) -> i64 {
    let total_interceptors = format!("{:?}", self.kit.current_behavior()).matches("Interceptor(").count();
    total_interceptors.saturating_sub(1) as i64
  }

  fn wrap_with_transform(&mut self, matcher_id: i64) {
    if matcher_id == 1 {
      let wrapped = self.kit.current_behavior().clone().transform_messages(&self.primary_transformer);
      self.kit = BehaviorTestKit::new(wrapped);
      self.last_outcome = String::from("Deduplicated");
      return;
    }

    let wrapped = self.kit.current_behavior().clone().transform_messages(|msg: OuterMsg| Some(msg));
    let result = panic::catch_unwind(AssertUnwindSafe(|| BehaviorTestKit::new(wrapped)));
    match result {
      | Ok(kit) => {
        self.kit = kit;
        self.last_outcome = String::from("Wrapped");
      },
      | Err(_) => {
        self.alive = false;
        self.conflict_panicked = true;
        self.last_outcome = String::from("ConflictPanic");
      },
    }
  }

  fn receive_message(&mut self, type_matches: bool, pf_matches: bool) {
    if !type_matches {
      self.kit.self_inbox().actor_ref().unsafe_upcast::<InnerMsg>().tell(InnerMsg::DirectBypass);
      self.kit.run_one();
      self.last_outcome = String::from("Bypassed");
      return;
    }
    self.kit.run(OuterMsg { matched: pf_matches });
    if self.kit.returned_behavior().is_unhandled() {
      self.unhandled_count += 1;
      self.last_outcome = String::from("Unhandled");
    } else {
      self.last_outcome = String::from("Transformed");
    }
  }

  fn receive_signal(&mut self) {
    self.kit.signal(&Signal::PostStop);
    self.last_outcome = String::from("Signal");
  }

  fn receive_monitored(&mut self, fails: bool) {
    let kit = ActorTestKit::new("MonitorOrder");
    let events = kit.create_test_probe::<String>();
    let target = events.actor_ref().clone();
    let behavior = Behaviors::receive_message(move |message: String| {
      assert_eq!(message, "monitor");
      if fails {
        target.tell(String::from("failed"));
        panic!("monitored target failed");
      }
      target.tell(String::from("returned"));
      Behaviors::same()
    });
    let actor = kit.spawn(Behaviors::monitor(events.actor_ref().clone(), behavior));
    let send = || actor.tell(String::from("monitor"));
    if fails {
      LoggingTestKit::error("monitored target failed").expect(kit.system(), send);
      events.expect_terminated(&actor);
      self.alive = false;
    } else {
      send();
    }
    self.monitor_events = events.receive_messages(2);
    self.last_outcome = self.monitor_events[1].clone();
    if !fails {
      send();
      assert_eq!(events.receive_messages(2), ["monitor", "returned"]);
    }
  }

  fn step(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "receiveMonitored(false)" => self.receive_monitored(false),
      | "receiveMonitored(true)" => self.receive_monitored(true),
      | "wrapWithTransform(1)" => self.wrap_with_transform(1),
      | "wrapWithTransform(2)" => self.wrap_with_transform(2),
      | "receiveMessage(true, true)" => self.receive_message(true, true),
      | "receiveMessage(true, false)" => self.receive_message(true, false),
      | "receiveMessage(false, true)" => self.receive_message(false, true),
      | "receiveSignal" => self.receive_signal(),
      | other if other.starts_with("all {") => {},
      | other => panic!("unexpected Quint action: {other}"),
    }
  }

  fn check(&self, trace: &str, step: usize, expected: &State) -> Result<(), ReplayMismatch> {
    let mismatch = |field: &'static str, actual: String, expected_val: String| ReplayMismatch {
      trace: trace.to_owned(),
      step,
      action: expected.action.clone(),
      field,
      actual,
      expected: expected_val,
    };
    if self.alive != expected.alive {
      return Err(mismatch("alive", self.alive.to_string(), expected.alive.to_string()));
    }
    if self.conflict_panicked != expected.conflict_panicked {
      return Err(mismatch(
        "conflictPanicked",
        self.conflict_panicked.to_string(),
        expected.conflict_panicked.to_string(),
      ));
    }
    let observed_depth = self.observed_transform_depth();
    if observed_depth != expected.transform_depth.as_i64() {
      return Err(mismatch(
        "transformDepth",
        observed_depth.to_string(),
        expected.transform_depth.as_i64().to_string(),
      ));
    }
    let transformed = self.transformed_count.load(Ordering::SeqCst);
    if transformed != expected.transformed_count.as_i64() {
      return Err(mismatch(
        "transformedCount",
        transformed.to_string(),
        expected.transformed_count.as_i64().to_string(),
      ));
    }
    let bypassed = self.bypassed_count.load(Ordering::SeqCst);
    if bypassed != expected.bypassed_count.as_i64() {
      return Err(mismatch("bypassedCount", bypassed.to_string(), expected.bypassed_count.as_i64().to_string()));
    }
    if self.unhandled_count != expected.unhandled_count.as_i64() {
      return Err(mismatch(
        "unhandledCount",
        self.unhandled_count.to_string(),
        expected.unhandled_count.as_i64().to_string(),
      ));
    }
    let delivered = self.delivered_count.load(Ordering::SeqCst);
    if delivered != expected.delivered_count.as_i64() {
      return Err(mismatch("deliveredCount", delivered.to_string(), expected.delivered_count.as_i64().to_string()));
    }
    let signals = self.signal_count.load(Ordering::SeqCst);
    if signals != expected.signal_count.as_i64() {
      return Err(mismatch("signalCount", signals.to_string(), expected.signal_count.as_i64().to_string()));
    }
    if self.monitor_events != expected.monitor_events {
      return Err(mismatch("monitorEvents", self.monitor_events.join(","), expected.monitor_events.join(",")));
    }
    if self.last_outcome != expected.last_outcome {
      return Err(mismatch("lastOutcome", self.last_outcome.clone(), expected.last_outcome.clone()));
    }
    Ok(())
  }
}

fn replay_trace(name: &str, states: &[State]) -> Result<(), ReplayMismatch> {
  let mut harness = ReplayHarness::new();
  for (idx, state) in states.iter().enumerate() {
    harness.step(&state.action);
    harness.check(name, idx, state)?;
  }
  Ok(())
}

fn replay_fixture(json: &str) -> Result<(), ReplayMismatch> {
  let traces: BTreeMap<String, Vec<State>> = serde_json::from_str(json).expect("valid trace fixture json");
  for (name, states) in traces {
    replay_trace(&name, &states)?;
  }
  Ok(())
}

#[test]
fn typed_behavior_interceptor_replays_selected_runs() {
  let json = include_str!("typed_behavior_interceptor_traces.json");
  if let Err(err) = replay_fixture(json) {
    panic!("positive Quint trace replay failed: {err:?}");
  }
}

#[test]
fn monitor_rejects_target_before_monitor() {
  let json = include_str!("typed_behavior_interceptor_target_before_monitor_traces.json");
  let traces: BTreeMap<String, Vec<State>> = serde_json::from_str(json).unwrap();
  for (name, action, outcome) in [
    ("monitorReturnTest", "receiveMonitored(false)", "returned"),
    ("monitorFailureTest", "receiveMonitored(true)", "failed"),
  ] {
    let mismatch = replay_trace(name, &traces[name]).expect_err("target-first order must diverge");
    assert_eq!(mismatch.step, 1);
    assert_eq!(mismatch.action, action);
    assert_eq!(mismatch.field, "monitorEvents");
    assert_eq!(mismatch.actual, format!("monitor,{outcome}"));
    assert_eq!(mismatch.expected, format!("{outcome},monitor"));
  }
}

#[test]
fn typed_behavior_interceptor_rejects_broken_mutants() {
  let cases = [
    (
      "different_transform_allowed",
      include_str!("typed_behavior_interceptor_different_transform_allowed_traces.json"),
      "wrapWithTransform(2)",
      "alive",
      "false",
      "true",
    ),
    (
      "same_transform_duplicates",
      include_str!("typed_behavior_interceptor_same_transform_duplicates_traces.json"),
      "wrapWithTransform(1)",
      "transformDepth",
      "1",
      "2",
    ),
    (
      "mismatch_intercepted_instead_of_bypassed",
      include_str!("typed_behavior_interceptor_mismatch_intercepted_instead_of_bypassed_traces.json"),
      "receiveMessage(false, true)",
      "transformedCount",
      "1",
      "2",
    ),
  ];
  for (name, json, expected_action, expected_field, expected_actual, expected_trace_val) in cases {
    let mismatch = replay_fixture(json).expect_err(&format!("mutant `{name}` must be rejected by Rust replay"));
    assert_eq!(mismatch.action, expected_action, "mutant `{name}` first diverging action");
    assert_eq!(mismatch.field, expected_field, "mutant `{name}` first diverging field");
    assert_eq!(mismatch.actual, expected_actual, "mutant `{name}` observed Rust value");
    assert_eq!(mismatch.expected, expected_trace_val, "mutant `{name}` broken mutant trace value");
  }
}

#[test]
fn heterogeneous_inner_self_send_and_inner_timers_bypass_outer_interceptor() {
  let mut kit = ActorTestKit::new("TypedInterceptorHeterogeneousBypass");
  let probe = kit.create_test_probe::<String>();
  let probe_ref = probe.actor_ref().clone();

  let behavior = Behaviors::with_timers(move |timers| {
    timers
      .start_single_timer("tick", String::from("from-timer"), Duration::from_millis(10))
      .expect("the scheduler takes the timer");
    let probe_ref = probe_ref.clone();
    Behaviors::receive(move |ctx: &mut dyn ActorContext<String>, msg: String| {
      assert!(ctx.as_erased_context().is_some());
      if msg == "trigger-self" {
        ctx.self_ref().tell(String::from("from-self"));
      }
      probe_ref.tell(msg);
      Behaviors::same()
    })
  })
  .transform_messages(|n: i32| if n == 1 { Some(String::from("trigger-self")) } else { Some(format!("num:{n}")) });

  let actor = kit.spawn(behavior);
  probe.expect_message(String::from("from-timer"));

  actor.tell(1);
  probe.expect_message(String::from("trigger-self"));
  probe.expect_message(String::from("from-self"));

  actor.tell(7);
  probe.expect_message(String::from("num:7"));
  kit.shutdown_test_kit();
}

#[test]
fn heterogeneous_inner_context_preserves_current_behavior_and_failure_slot() {
  let behavior = Behaviors::receive(|ctx: &mut dyn ActorContext<String>, msg: String| {
    let current = ctx.current_behavior();
    assert!(current.is_alive());
    assert!(ctx.keep_behavior_on_failure(&current));
    assert!(ctx.take_behavior_on_failure().is_some());
    if msg == "dead" {
      ctx.send_to_dead_letters(msg);
    }
    Behaviors::same()
  })
  .transform_messages(|n: i32| Some(if n == 0 { String::from("dead") } else { n.to_string() }));

  let mut kit = BehaviorTestKit::new(behavior);
  kit.run(1);
  kit.run(0);
}
