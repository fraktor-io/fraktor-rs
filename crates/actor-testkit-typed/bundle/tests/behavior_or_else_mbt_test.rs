// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the runs of `crates/actor-typed/kernel/specs/interface/behavior_or_else_contract.qnt`
//! directly against real `fraktor-actor-typed-kernel` composed `Behavior`s and
//! delegating `BehaviorInterceptor` (#1552).

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicI32, AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{
    AnyBehaviorInterceptor, Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal,
    SignalTarget,
  },
  context::ActorContext,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  behavior_test_kit::{BehaviorTestKit, TestInbox},
};
use serde::Deserialize;
use serde_json::{from_str, from_value, Map, Value};

#[derive(Clone, Debug)]
enum Ping {
  Ping1(ActorRef<Pong>),
  Shared(ActorRef<Pong>),
  Ping2(ActorRef<Pong>),
  Ping3(ActorRef<Pong>),
  Other,
  Stop1,
  Err2,
}

#[derive(Debug, PartialEq, Eq)]
struct Pong(i32);

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  alive: bool,
  c1: i32,
  c2: i32,
  c3: i32,
  last_msg: String,
  last_matched: i32,
  last_invoked_count: i32,
  last_reply: i32,
  unhandled_count: i32,
  in_flight_err: bool,
  post_stop_delivered: bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  actor: Observed,
}

struct ProbeCounters {
  c1: AtomicI32,
  c2: AtomicI32,
  c3: AtomicI32,
  last_matched: AtomicI32,
  last_invoked: AtomicUsize,
  fallback_calls: AtomicUsize,
  post_stop_seen: AtomicUsize,
}

impl ProbeCounters {
  fn new() -> Self {
    Self {
      c1: AtomicI32::new(0),
      c2: AtomicI32::new(0),
      c3: AtomicI32::new(0),
      last_matched: AtomicI32::new(0),
      last_invoked: AtomicUsize::new(0),
      fallback_calls: AtomicUsize::new(0),
      post_stop_seen: AtomicUsize::new(0),
    }
  }

  fn reset_step(&self) {
    self.last_matched.store(0, Ordering::SeqCst);
    self.last_invoked.store(0, Ordering::SeqCst);
    self.fallback_calls.store(0, Ordering::SeqCst);
  }
}

struct OrElseInterceptor {
  handlers: Mutex<Vec<Behavior<Ping>>>,
  probes: Arc<ProbeCounters>,
}

impl OrElseInterceptor {
  fn new(initial_handlers: Vec<Behavior<Ping>>, probes: Arc<ProbeCounters>) -> Self {
    Self { handlers: Mutex::new(initial_handlers), probes }
  }

  fn handler(&self, index: usize) -> Option<Behavior<Ping>> {
    self.handlers.lock().expect("handlers lock").get(index).cloned()
  }
}

impl BehaviorInterceptor<Ping> for OrElseInterceptor {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Ping>,
    message: Ping,
    target: &ReceiveTarget<'_, Ping>,
  ) -> Result<PartialReceive<Ping>, ActorError> {
    let mut index = 0;
    while let Some(handler) = self.handler(index) {
      let next = handler.interpret_message(ctx, message.clone())?.into_behavior();
      if next.is_unhandled() {
        index += 1;
      } else if !next.is_alive() {
        return Ok(PartialReceive::Handled(next));
      } else {
        let canonical = next.canonicalize(&handler, ctx)?;
        self.handlers.lock().expect("handlers lock")[index] = canonical;
        return Ok(PartialReceive::Handled(Behaviors::same()));
      }
    }
    target.apply(ctx, message)
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<Ping>,
    signal: &Signal,
    target: &SignalTarget<'_, Ping>,
  ) -> Result<Behavior<Ping>, ActorError> {
    if matches!(signal, Signal::PostStop) {
      self.probes.post_stop_seen.fetch_add(1, Ordering::SeqCst);
    }
    target.apply(ctx, signal)
  }

  fn is_same(&self, other: &AnyBehaviorInterceptor<'_>) -> bool {
    other.is::<OrElseInterceptor>()
  }
}

fn handler1(count: i32, probes: Arc<ProbeCounters>) -> Behavior<Ping> {
  Behaviors::receive_message_partial(move |message| match message {
    | Ping::Ping1(reply_to) | Ping::Shared(reply_to) => {
      let next_count = count + 1;
      probes.c1.store(next_count, Ordering::SeqCst);
      probes.last_matched.store(1, Ordering::SeqCst);
      probes.last_invoked.fetch_add(1, Ordering::SeqCst);
      reply_to.tell(Pong(next_count));
      PartialReceive::Handled(handler1(next_count, Arc::clone(&probes)))
    },
    | Ping::Stop1 => {
      probes.last_matched.store(1, Ordering::SeqCst);
      probes.last_invoked.fetch_add(1, Ordering::SeqCst);
      PartialReceive::Handled(Behaviors::stopped())
    },
    | other => PartialReceive::Unhandled(other),
  })
}

fn handler2(count: i32, probes: Arc<ProbeCounters>) -> Behavior<Ping> {
  Behaviors::try_receive_message(move |message| match message {
    | Ping::Ping2(reply_to) | Ping::Shared(reply_to) => {
      let next_count = count + 1;
      probes.c2.store(next_count, Ordering::SeqCst);
      probes.last_matched.store(2, Ordering::SeqCst);
      probes.last_invoked.fetch_add(1, Ordering::SeqCst);
      reply_to.tell(Pong(next_count));
      Ok(handler2(next_count, Arc::clone(&probes)))
    },
    | Ping::Err2 => {
      probes.last_matched.store(2, Ordering::SeqCst);
      probes.last_invoked.fetch_add(1, Ordering::SeqCst);
      Err(ActorError::custom("handler2_in_flight_err"))
    },
    | _ => Ok(Behaviors::unhandled()),
  })
}

fn handler3(count: i32, probes: Arc<ProbeCounters>) -> Behavior<Ping> {
  Behaviors::receive_message_partial(move |message| match message {
    | Ping::Ping3(reply_to) => {
      let next_count = count + 1;
      probes.c3.store(next_count, Ordering::SeqCst);
      probes.last_matched.store(3, Ordering::SeqCst);
      probes.last_invoked.fetch_add(1, Ordering::SeqCst);
      reply_to.tell(Pong(next_count));
      PartialReceive::Handled(handler3(next_count, Arc::clone(&probes)))
    },
    | other => PartialReceive::Unhandled(other),
  })
}

fn fallback_target(probes: Arc<ProbeCounters>) -> Behavior<Ping> {
  Behaviors::receive_with_signal(
    move |_ctx, _message| {
      probes.fallback_calls.fetch_add(1, Ordering::SeqCst);
      Behaviors::unhandled()
    },
    |_ctx, signal| match signal {
      | Signal::PostStop => Behaviors::stopped(),
      | _ => Behaviors::unhandled(),
    },
  )
}

fn intercepted_or_else(probes: Arc<ProbeCounters>, fallback: Behavior<Ping>) -> Behavior<Ping> {
  let handlers =
    vec![handler1(0, Arc::clone(&probes)), handler2(0, Arc::clone(&probes)), handler3(0, Arc::clone(&probes))];
  Behaviors::intercept(move || OrElseInterceptor::new(handlers.clone(), Arc::clone(&probes)), fallback)
}

type FnHandler = Box<dyn Fn(&Ping) -> Behavior<Ping> + Send + Sync>;
type PartialFnHandler = Box<dyn Fn(&Ping) -> Option<Behavior<Ping>> + Send + Sync>;

fn updated_counter(counters: &BTreeMap<&'static str, i32>, key: &'static str) -> (BTreeMap<&'static str, i32>, i32) {
  let mut next = counters.clone();
  let count = next.get(key).copied().unwrap_or(0) + 1;
  next.insert(key, count);
  (next, count)
}

fn fn_handler(
  counters: &BTreeMap<&'static str, i32>,
  key: &'static str,
  select: fn(&Ping) -> Option<&ActorRef<Pong>>,
) -> FnHandler {
  let counters = counters.clone();
  Box::new(move |command| match select(command) {
    | Some(reply_to) => {
      let (next, count) = updated_counter(&counters, key);
      reply_to.tell(Pong(count));
      function_or_else(next)
    },
    | None => Behaviors::unhandled(),
  })
}

fn handle_fn_list(command: &Ping, handlers: &[FnHandler]) -> Behavior<Ping> {
  match handlers.split_first() {
    | None => Behaviors::unhandled(),
    | Some((head, tail)) => {
      let next = head(command);
      if next.is_unhandled() {
        handle_fn_list(command, tail)
      } else {
        next
      }
    },
  }
}

fn function_or_else(counters: BTreeMap<&'static str, i32>) -> Behavior<Ping> {
  let handlers = vec![
    fn_handler(&counters, "ping1", |command| match command {
      | Ping::Ping1(reply_to) | Ping::Shared(reply_to) => Some(reply_to),
      | _ => None,
    }),
    fn_handler(&counters, "ping2", |command| match command {
      | Ping::Ping2(reply_to) | Ping::Shared(reply_to) => Some(reply_to),
      | _ => None,
    }),
    fn_handler(&counters, "ping3", |command| match command {
      | Ping::Ping3(reply_to) => Some(reply_to),
      | _ => None,
    }),
  ];
  Behaviors::receive_message(move |command| handle_fn_list(&command, &handlers))
}

fn partial_fn_handler(
  counters: &BTreeMap<&'static str, i32>,
  key: &'static str,
  select: fn(&Ping) -> Option<&ActorRef<Pong>>,
) -> PartialFnHandler {
  let counters = counters.clone();
  Box::new(move |command| {
    let reply_to = select(command)?;
    let (next, count) = updated_counter(&counters, key);
    reply_to.tell(Pong(count));
    Some(partial_function_or_else(next))
  })
}

fn handle_partial_list(command: &Ping, handlers: &[PartialFnHandler]) -> Behavior<Ping> {
  match handlers.split_first() {
    | None => Behaviors::unhandled(),
    | Some((head, tail)) => head(command).unwrap_or_else(|| handle_partial_list(command, tail)),
  }
}

fn partial_function_or_else(counters: BTreeMap<&'static str, i32>) -> Behavior<Ping> {
  let handlers = vec![
    partial_fn_handler(&counters, "ping1", |command| match command {
      | Ping::Ping1(reply_to) | Ping::Shared(reply_to) => Some(reply_to),
      | _ => None,
    }),
    partial_fn_handler(&counters, "ping2", |command| match command {
      | Ping::Ping2(reply_to) | Ping::Shared(reply_to) => Some(reply_to),
      | _ => None,
    }),
    partial_fn_handler(&counters, "ping3", |command| match command {
      | Ping::Ping3(reply_to) => Some(reply_to),
      | _ => None,
    }),
  ];
  Behaviors::receive_message(move |command| handle_partial_list(&command, &handlers))
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let parsed: Map<String, Value> = from_str(json).expect("fixture decodes");
  parsed.into_iter().map(|(name, rows)| (name, from_value(rows).expect("rows decode"))).collect()
}

fn initial_observed() -> Observed {
  Observed {
    alive: true,
    c1: 0,
    c2: 0,
    c3: 0,
    last_msg: String::from("None"),
    last_matched: 0,
    last_invoked_count: 0,
    last_reply: 0,
    unhandled_count: 0,
    in_flight_err: false,
    post_stop_delivered: false,
  }
}

fn drain_all_replies(inbox: &TestInbox<Pong>) -> Vec<Pong> {
  let mut replies = Vec::new();
  while inbox.has_messages() {
    replies.push(inbox.receive_message());
  }
  replies
}

fn single_reply_or_zero(replies: &[Pong]) -> i32 {
  match replies {
    | [] => 0,
    | [Pong(value)] => {
      assert!(*value > 0, "unexpected Pong(0) reply; no-reply must be empty inbox");
      *value
    },
    | many => panic!("expected at most 1 reply per step, got {many:?}"),
  }
}

fn record_probes(probes: &ProbeCounters, inbox: &TestInbox<Pong>, label: &str, state: &mut Observed) {
  let replies = drain_all_replies(inbox);
  state.c1 = probes.c1.load(Ordering::SeqCst);
  state.c2 = probes.c2.load(Ordering::SeqCst);
  state.c3 = probes.c3.load(Ordering::SeqCst);
  state.last_msg = String::from(label);
  state.last_matched = probes.last_matched.load(Ordering::SeqCst);
  state.last_invoked_count = probes.last_invoked.load(Ordering::SeqCst) as i32;
  state.last_reply = single_reply_or_zero(&replies);
}

fn apply_message_step(
  behavior: &mut Behavior<Ping>,
  ctx: &mut dyn ActorContext<Ping>,
  message: Ping,
  label: &str,
  inbox: &TestInbox<Pong>,
  probes: &ProbeCounters,
  state: &mut Observed,
) {
  probes.reset_step();
  let expect_fallback = matches!(message, Ping::Other);
  match behavior.interpret_message(ctx, message).map(PartialReceive::into_behavior) {
    | Ok(next) => {
      if next.is_unhandled() {
        state.unhandled_count += 1;
      }
      let canonical = next.canonicalize(behavior, ctx).expect("canonicalize succeeds");
      *behavior = canonical;
      state.alive = behavior.is_alive();
      state.in_flight_err = false;
    },
    | Err(_) => {
      state.in_flight_err = true;
    },
  }
  let expected_fallback_calls = usize::from(expect_fallback);
  assert_eq!(
    probes.fallback_calls.load(Ordering::SeqCst),
    expected_fallback_calls,
    "fallback target call count mismatch on {label}"
  );
  record_probes(probes, inbox, label, state);
}

fn replay_interceptor(rows: &[Row]) -> Result<(), Box<Diverged>> {
  assert_eq!(rows.first().map(|r| r.action.as_str()), Some("init"));
  let probes = Arc::new(ProbeCounters::new());
  let inbox = TestInbox::<Pong>::named("mbt-reply");
  let mut stub = BehaviorTestKit::new(Behaviors::ignore::<Ping>());
  let mut behavior = intercepted_or_else(Arc::clone(&probes), fallback_target(Arc::clone(&probes)))
    .start(stub.context_mut())
    .expect("start succeeds");
  let mut state = initial_observed();

  for row in rows {
    match row.action.as_str() {
      | "init" => {},
      | "sendPing1" => apply_message_step(
        &mut behavior,
        stub.context_mut(),
        Ping::Ping1(inbox.actor_ref().clone()),
        "Ping1",
        &inbox,
        &probes,
        &mut state,
      ),
      | "sendPingShared" => apply_message_step(
        &mut behavior,
        stub.context_mut(),
        Ping::Shared(inbox.actor_ref().clone()),
        "PingShared",
        &inbox,
        &probes,
        &mut state,
      ),
      | "sendPing2" => apply_message_step(
        &mut behavior,
        stub.context_mut(),
        Ping::Ping2(inbox.actor_ref().clone()),
        "Ping2",
        &inbox,
        &probes,
        &mut state,
      ),
      | "sendPing3" => apply_message_step(
        &mut behavior,
        stub.context_mut(),
        Ping::Ping3(inbox.actor_ref().clone()),
        "Ping3",
        &inbox,
        &probes,
        &mut state,
      ),
      | "sendPingOther" => {
        apply_message_step(&mut behavior, stub.context_mut(), Ping::Other, "PingOther", &inbox, &probes, &mut state)
      },
      | "stopHandler1" => {
        apply_message_step(&mut behavior, stub.context_mut(), Ping::Stop1, "Stop1", &inbox, &probes, &mut state)
      },
      | "sendErr2" => {
        apply_message_step(&mut behavior, stub.context_mut(), Ping::Err2, "Err2", &inbox, &probes, &mut state)
      },
      | "deliverPostStop" => {
        probes.reset_step();
        let was_alive = behavior.is_alive();
        let next = behavior.interpret_signal(stub.context_mut(), &Signal::PostStop).expect("PostStop succeeds");
        behavior = next.canonicalize(&behavior, stub.context_mut()).expect("PostStop canonicalize succeeds");
        if was_alive {
          assert_eq!(probes.post_stop_seen.load(Ordering::SeqCst), 1, "interceptor must see PostStop");
        }
        state.alive = behavior.is_alive();
        state.post_stop_delivered = true;
        record_probes(&probes, &inbox, "PostStop", &mut state);
      },
      | other => panic!("unexpected Quint action: {other}"),
    }
    if state != row.state {
      return Err(Box::new(Diverged { step: row.action.clone(), model: row.state.clone(), actor: state }));
    }
  }
  Ok(())
}

fn replay_list_composition(behavior: Behavior<Ping>, rows: &[Row]) {
  let inbox = TestInbox::<Pong>::named("list-reply");
  let mut testkit = BehaviorTestKit::new(behavior);
  for row in rows {
    match row.action.as_str() {
      | "init" => {},
      | "sendPing1" => {
        testkit.run(Ping::Ping1(inbox.actor_ref().clone()));
        assert_eq!(drain_all_replies(&inbox), vec![Pong(row.state.last_reply)]);
      },
      | "sendPingShared" => {
        testkit.run(Ping::Shared(inbox.actor_ref().clone()));
        assert_eq!(drain_all_replies(&inbox), vec![Pong(row.state.last_reply)]);
      },
      | "sendPing2" => {
        testkit.run(Ping::Ping2(inbox.actor_ref().clone()));
        assert_eq!(drain_all_replies(&inbox), vec![Pong(row.state.last_reply)]);
      },
      | "sendPing3" => {
        testkit.run(Ping::Ping3(inbox.actor_ref().clone()));
        assert_eq!(drain_all_replies(&inbox), vec![Pong(row.state.last_reply)]);
      },
      | "sendPingOther" => {
        testkit.run(Ping::Other);
        assert!(drain_all_replies(&inbox).is_empty());
        assert!(testkit.returned_behavior().is_unhandled(), "unmatched Ping::Other must return unhandled");
      },
      | "stopHandler1" | "sendErr2" | "deliverPostStop" => {},
      | other => panic!("unexpected Quint action: {other}"),
    }
  }
}

fn replay_fallthrough(rows: &[Row], fallback: Behavior<Ping>) -> Result<(), String> {
  let kit = ActorTestKit::new("OrElseFallthrough");
  let events = kit.create_unhandled_message_probe();
  let replies = kit.create_test_probe::<Pong>();
  let actor = kit.spawn(intercepted_or_else(Arc::new(ProbeCounters::new()), fallback));
  let mut carried = 0;
  for row in rows {
    match row.action.as_str() {
      | "init" => {},
      | "sendPing1" => actor.tell(Ping::Ping1(replies.actor_ref().clone())),
      | "sendPing2" => actor.tell(Ping::Ping2(replies.actor_ref().clone())),
      | "sendPingOther" => {
        actor.tell(Ping::Other);
        let event = events.receive_message();
        if event.with_message::<Ping, _>(|ping| matches!(ping, Ping::Other)) == Some(true)
          && row.state.last_msg == "PingOther"
        {
          carried += 1;
        }
      },
      | action => panic!("unexpected fallthrough action {action}"),
    }
    if carried != row.state.unhandled_count {
      return Err(row.action.clone());
    }
    if row.state.last_reply != 0 {
      replies.expect_message(Pong(row.state.last_reply));
    }
  }
  events.expect_no_message();
  replies.expect_no_message();
  Ok(())
}

#[test]
fn behavior_or_else_replays_positive_runs() {
  let traces = runs(include_str!("behavior_or_else_traces.json"));
  assert_eq!(traces.len(), 5);
  for (name, rows) in &traces {
    replay_interceptor(rows).unwrap_or_else(|div| panic!("run `{name}` diverged: {div:?}"));
    if name == "unhandledFallthroughPreservesStateTest" {
      replay_fallthrough(rows, Behaviors::empty()).expect("each fallback must return Ping::Other");
    }
    if matches!(
      name.as_str(),
      "firstMatchingSequenceTest" | "overlappingFirstMatchPriorityTest" | "unhandledFallthroughPreservesStateTest"
    ) {
      replay_list_composition(function_or_else(BTreeMap::new()), rows);
      replay_list_composition(partial_function_or_else(BTreeMap::new()), rows);
    }
  }
}

#[test]
fn behavior_or_else_rejects_mutant_controls() {
  let (_, rows) = runs(include_str!("behavior_or_else_traces.json"))
    .into_iter()
    .find(|(name, _)| name == "unhandledFallthroughPreservesStateTest")
    .expect("fallthrough trace");
  let consuming = Behaviors::receive_message(|_: Ping| Behaviors::unhandled());
  assert_eq!(replay_fallthrough(&rows, consuming).unwrap_err(), "sendPingOther");

  let mutants: [(&str, &str, &str); 6] = [
    (
      "continue_after_first_match",
      include_str!("behavior_or_else_continue_after_first_match_traces.json"),
      "sendPingShared",
    ),
    (
      "reverse_handler_priority",
      include_str!("behavior_or_else_reverse_handler_priority_traces.json"),
      "sendPingShared",
    ),
    (
      "discard_matched_next_state",
      include_str!("behavior_or_else_discard_matched_next_state_traces.json"),
      "sendPing2",
    ),
    (
      "rewind_other_handler_state",
      include_str!("behavior_or_else_rewind_other_handler_state_traces.json"),
      "sendPing2",
    ),
    ("ignore_stop_from_handler", include_str!("behavior_or_else_ignore_stop_from_handler_traces.json"), "stopHandler1"),
    ("commit_on_handler_error", include_str!("behavior_or_else_commit_on_handler_error_traces.json"), "sendErr2"),
  ];

  for (label, json, expected_step) in mutants {
    let traces = runs(json);
    assert!(!traces.is_empty(), "mutant `{label}` must have at least one run");
    for (run_name, rows) in &traces {
      let err = replay_interceptor(rows)
        .expect_err(&format!("mutant `{label}` ({run_name}) must diverge from real fraktor-actor-typed-kernel"));
      assert_eq!(
        err.step, expected_step,
        "mutant `{label}` ({run_name}) diverged at `{}` instead of `{expected_step}`: {err:?}",
        err.step
      );
      assert_ne!(err.model, err.actor, "mutant `{label}` ({run_name}) must differ from real actor state");
    }
  }
}
