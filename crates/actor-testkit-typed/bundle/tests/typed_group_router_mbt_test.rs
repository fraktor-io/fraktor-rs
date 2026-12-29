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

//! 1:1 real-path MBT replay of `crates/actor-typed/kernel/specs/interface/typed_group_router_contract.qnt`
//! (#134) against `Routers::group` on `ActorTestKit`, plus negative controls.

use std::{
  any::type_name,
  collections::BTreeMap,
  sync::{mpsc, Arc},
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_ref::ActorRef as ClassicActorRef,
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor as ClassicActor, ActorContext as ClassicActorContext, Dropped as ClassicDropped, Props as ClassicProps,
  },
  event::EventClass,
  message::Message,
  serialization::SerializationSettings,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::Behaviors,
  context::ActorContext,
  eventstream::Dropped,
  internal::actor_ref::ActorRefImpl,
  receptionist::{Listing, Receptionist, Registered, ServiceKey},
  routing::Routers,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use serde::Deserialize;

const WARMUP_MSG: &str = "__warmup__";

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Frame {
  action: String,
  phase: String,
  last_delivered: i64,
  delivered_count: usize,
  dropped_no_routees: usize,
  dropped_stash_full: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ObservedEvent {
  Delivered(i64, String),
  DroppedNoRoutees,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
  phase: String,
  last_delivered: i64,
  delivered_count: usize,
  dropped_no_routees: usize,
  dropped_stash_full: usize,
}

impl Observed {
  fn of(frame: &Frame) -> Self {
    Self {
      phase: frame.phase.clone(),
      last_delivered: frame.last_delivered,
      delivered_count: frame.delivered_count,
      dropped_no_routees: frame.dropped_no_routees,
      dropped_stash_full: frame.dropped_stash_full,
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ReplayMismatch {
  run: String,
  step: usize,
  action: String,
  expected: Observed,
  observed: Observed,
}

/// Wraps a local routee reference with a synthetic remote address so
/// `prefer_local_routees` can be exercised on a single-node `ActorTestKit`.
struct RemoteAddressRef {
  delegate: ActorRef<String>,
  path: ActorPath,
}

impl RemoteAddressRef {
  fn wrap(delegate: ActorRef<String>, name: &str) -> ActorRef<String> {
    let address = Address::with_host_port("pekko", "Remote", "10.0.0.2", 25520);
    let path = RootActorPath::new(address).with_child("user").with_child(name);
    ActorRef::new(Arc::new(Self { delegate, path }))
  }
}

impl ActorRefImpl<String> for RemoteAddressRef {
  fn tell(&self, message: String) {
    self.delegate.tell(message);
  }

  fn path(&self) -> &ActorPath {
    &self.path
  }

  fn uid(&self) -> i32 {
    self.delegate.uid()
  }

  fn classic_ref(&self) -> Option<ClassicActorRef> {
    self.delegate.classic_ref()
  }
}

fn parse_bool_arg(action: &str) -> bool {
  let inner = action
    .strip_prefix("initWith(")
    .and_then(|rest| rest.strip_suffix(')'))
    .unwrap_or_else(|| panic!("expected initWith(<bool>), got {action}"));
  match inner {
    | "true" => true,
    | "false" => false,
    | other => panic!("unexpected bool argument: {other}"),
  }
}

fn parse_id_set(set_expr: &str) -> Vec<usize> {
  let inner = set_expr
    .trim()
    .strip_prefix("Set(")
    .and_then(|rest| rest.strip_suffix(')'))
    .unwrap_or_else(|| panic!("expected Set(...), got {set_expr}"));
  if inner.trim().is_empty() {
    return Vec::new();
  }
  inner
    .split(',')
    .map(|item| item.trim().parse::<usize>().unwrap_or_else(|err| panic!("bad routee id {item}: {err}")))
    .collect()
}

fn parse_listing_args(action: &str) -> (Vec<usize>, Vec<usize>) {
  let inner = action
    .strip_prefix("receiveListing(")
    .and_then(|rest| rest.strip_suffix(')'))
    .unwrap_or_else(|| panic!("expected receiveListing(...), got {action}"));
  let split_at = inner.find("),").unwrap_or_else(|| panic!("expected two Set args in {action}"));
  let reachable = parse_id_set(&inner[..=split_at]);
  let all = parse_id_set(&inner[split_at + 2..]);
  (reachable, all)
}

struct DroppedForwarder {
  events: ActorRef<ObservedEvent>,
  events_tx: mpsc::Sender<ObservedEvent>,
  warmup_ref: ActorRef<()>,
}

impl ClassicActor for DroppedForwarder {
  fn receive(&mut self, _ctx: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(classic) = message.downcast_ref::<ClassicDropped>() {
      let dropped = Dropped::from_classic(classic.clone());
      let is_warmup = dropped.with_message::<String, bool>(|text| text == WARMUP_MSG).unwrap_or(false);
      if is_warmup {
        self.warmup_ref.tell(());
      } else {
        self.events.tell(ObservedEvent::DroppedNoRoutees);
        let _ = self.events_tx.send(ObservedEvent::DroppedNoRoutees);
      }
    }
    Ok(())
  }
}

fn attach_dropped_forwarder(
  kit: &ActorTestKit,
  events: ActorRef<ObservedEvent>,
  events_tx: mpsc::Sender<ObservedEvent>,
) -> TestProbe<()> {
  let warmup_probe = kit.create_test_probe::<()>();
  let warmup_ref = warmup_probe.actor_ref().clone();
  let props = ClassicProps::new(move || DroppedForwarder {
    events: events.clone(),
    events_tx: events_tx.clone(),
    warmup_ref: warmup_ref.clone(),
  });
  let classic_forwarder = kit
    .system()
    .classic()
    .downgrade()
    .system_actor_of(props, "typedGroupRouterMbtDroppedForwarder")
    .expect("dropped forwarder actor starts");
  assert!(kit.system().classic().event_stream().subscribe(Some(classic_forwarder), EventClass::of::<ClassicDropped>()));
  warmup_probe
}

fn spawn_routees(
  kit: &ActorTestKit,
  events: &ActorRef<ObservedEvent>,
  events_tx: &mpsc::Sender<ObservedEvent>,
) -> [ActorRef<String>; 3] {
  let r0 = spawn_routee(kit, "routee-0", 0, events.clone(), events_tx.clone());
  let r1 = spawn_routee(kit, "routee-1", 1, events.clone(), events_tx.clone());
  let r2_local = spawn_routee(kit, "routee-2", 2, events.clone(), events_tx.clone());
  let r2 = RemoteAddressRef::wrap(r2_local, "routee-2");
  [r0, r1, r2]
}

fn spawn_routee(
  kit: &ActorTestKit,
  name: &str,
  id: i64,
  events: ActorRef<ObservedEvent>,
  events_tx: mpsc::Sender<ObservedEvent>,
) -> ActorRef<String> {
  kit.spawn_named(
    Behaviors::receive_message(move |payload: String| {
      events.tell(ObservedEvent::Delivered(id, payload.clone()));
      let _ = events_tx.send(ObservedEvent::Delivered(id, payload));
      Behaviors::same()
    }),
    name,
  )
}

fn check_frame(run_name: &str, step: usize, frame: &Frame, observed: &Observed) -> Result<(), Box<ReplayMismatch>> {
  let expected = Observed::of(frame);
  if observed != &expected {
    return Err(Box::new(ReplayMismatch {
      run: run_name.to_owned(),
      step,
      action: frame.action.clone(),
      expected,
      observed: observed.clone(),
    }));
  }
  Ok(())
}

fn apply_observed_event(state: &mut Observed, event: ObservedEvent, delivered_payloads: &mut Vec<(i64, String)>) {
  match event {
    | ObservedEvent::Delivered(id, payload) => {
      state.last_delivered = id;
      state.delivered_count += 1;
      delivered_payloads.push((id, payload));
    },
    | ObservedEvent::DroppedNoRoutees => {
      state.last_delivered = -1;
      state.dropped_no_routees += 1;
    },
  }
}

fn replay_run(run_name: &str, frames: &[Frame]) -> Result<(), Box<ReplayMismatch>> {
  let settings = SerializationSettings::default()
    .with_serialize_messages(true)
    .with_no_verification_prefixes(&[type_name::<String>()]);
  let kit = ActorTestKit::with_setup(
    &format!("TypedGroupRouterMbt-{run_name}"),
    ActorSystemSetup::empty().with_setup(settings),
  );
  let events_probe = kit.create_test_probe::<ObservedEvent>();
  let (events_tx, events_rx) = mpsc::channel();
  let warmup_probe = attach_dropped_forwarder(&kit, events_probe.actor_ref().clone(), events_tx.clone());
  let routees = spawn_routees(&kit, events_probe.actor_ref(), &events_tx);

  let prefer_local = parse_bool_arg(&frames[0].action);
  let key = ServiceKey::<String>::new(format!("mbt-{run_name}"));
  let initial_send_steps: Vec<usize> = frames
    .iter()
    .enumerate()
    .skip(1)
    .take_while(|(_, f)| !f.action.starts_with("receiveListing("))
    .filter_map(|(step, f)| (f.action == "send").then_some(step))
    .collect();
  let has_initial_sends = !initial_send_steps.is_empty();

  let mut state = Observed {
    phase: "initial".to_owned(),
    last_delivered: -1,
    delivered_count: 0,
    dropped_no_routees: 0,
    dropped_stash_full: 0,
  };
  check_frame(run_name, 0, &frames[0], &state)?;

  let router = if has_initial_sends {
    let first_listing =
      frames.iter().find(|f| f.action.starts_with("receiveListing(")).expect("initial-send run must have a listing");
    let (reachable, _) = parse_listing_args(&first_listing.action);
    let reg_probe = kit.create_test_probe::<Registered>();
    for id in reachable {
      kit.system().receptionist().tell(Receptionist::register_with_reply(
        &key,
        routees[id].clone(),
        reg_probe.actor_ref().clone(),
      ));
      let _ack = reg_probe.receive_message();
    }
    // Spawn the group router inside a setup block and enqueue all initial
    // messages before returning so they sit ahead of the receptionist's first
    // Listing in the router's FIFO mailbox.
    let router_probe = kit.create_test_probe::<ActorRef<String>>();
    let router_reply = router_probe.actor_ref().clone();
    let key_for_setup = key.clone();
    let initial_payloads: Vec<String> = initial_send_steps.iter().map(|step| format!("msg-{step}")).collect();
    let _launcher = kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
      let router = ctx.spawn_anonymous(
        Routers::group(key_for_setup.clone()).with_round_robin_routing_prefer_local(prefer_local).into(),
      );
      for payload in &initial_payloads {
        router.tell(payload.clone());
      }
      router_reply.tell(router);
      Behaviors::empty()
    }));
    router_probe.receive_message()
  } else {
    let router = kit.spawn(Routers::group(key.clone()).with_round_robin_routing_prefer_local(prefer_local).into());
    // Wait until LocalReceptionist has delivered its initial empty listing so
    // subsequent synthetic listings drive the active GroupRouterImpl directly.
    router.tell(WARMUP_MSG.to_owned());
    warmup_probe.expect_message(());
    router
  };

  let mut pending_initial_payloads: Vec<String> = Vec::new();
  let mut delivered_payloads: Vec<(i64, String)> = Vec::new();

  for (step, frame) in frames.iter().enumerate().skip(1) {
    if frame.action == "send" {
      let payload = format!("msg-{step}");
      if state.phase == "initial" {
        pending_initial_payloads.push(payload);
        // Observe any events already emitted by the system (e.g. if a buggy
        // implementation dropped or delivered messages during initial phase).
        while let Ok(event) = events_rx.try_recv() {
          apply_observed_event(&mut state, event, &mut delivered_payloads);
        }
        state.last_delivered = -1;
      } else {
        router.tell(payload);
        let event = events_probe.receive_message();
        let _ = events_rx.try_recv();
        apply_observed_event(&mut state, event, &mut delivered_payloads);
      }
    } else if frame.action.starts_with("receiveListing(") {
      let (reachable_ids, all_ids) = parse_listing_args(&frame.action);
      if state.phase == "initial" && has_initial_sends {
        state.phase = "active".to_owned();
        state.last_delivered = -1;
        let start_len = delivered_payloads.len();
        for _ in 0..pending_initial_payloads.len() {
          let event = events_probe.receive_message();
          let _ = events_rx.try_recv();
          apply_observed_event(&mut state, event, &mut delivered_payloads);
        }
        let received_payloads: Vec<&str> =
          delivered_payloads[start_len..].iter().map(|(_, text)| text.as_str()).collect();
        let expected_payloads: Vec<&str> = pending_initial_payloads.iter().map(String::as_str).collect();
        assert_eq!(
          received_payloads, expected_payloads,
          "initial stashed messages must be replayed in FIFO order after the first listing"
        );
        pending_initial_payloads.clear();
      } else {
        let reachable: Vec<ActorRef<String>> = reachable_ids.into_iter().map(|id| routees[id].clone()).collect();
        let all: Vec<ActorRef<String>> = all_ids.into_iter().map(|id| routees[id].clone()).collect();
        router.unsafe_upcast::<Listing>().tell(Listing::with_reachability(&key, reachable, all, true));
        state.phase = "active".to_owned();
        state.last_delivered = -1;
      }
    } else {
      panic!("unexpected action in {run_name} step {step}: {}", frame.action);
    }

    check_frame(run_name, step, frame, &state)?;
  }
  Ok(())
}

fn replay_fixture(json: &str) -> Result<(), Box<ReplayMismatch>> {
  let runs: BTreeMap<String, Vec<Frame>> = serde_json::from_str(json).expect("valid fixture json");
  for (name, frames) in &runs {
    replay_run(name, frames)?;
  }
  Ok(())
}

#[test]
fn typed_group_router_replays_the_runs() {
  replay_fixture(include_str!("typed_group_router_traces.json")).expect("positive traces must match");
}

#[test]
fn typed_group_router_rejects_ignoring_prefer_local() {
  let mismatch = replay_fixture(include_str!("typed_group_router_ignores_prefer_local_traces.json"))
    .expect_err("mutant ignoring prefer_local_routees must diverge");
  assert_eq!(mismatch.run, "preferLocalAndFallbackTest");
  assert_eq!(mismatch.step, 3);
  assert_eq!(mismatch.action, "send");
  assert_eq!(mismatch.expected.last_delivered, 2);
  assert_eq!(mismatch.observed.last_delivered, 0);
}

#[test]
fn typed_group_router_rejects_skipping_unreachable_fallback() {
  let mismatch = replay_fixture(include_str!("typed_group_router_skips_unreachable_fallback_traces.json"))
    .expect_err("mutant skipping unreachable fallback must diverge");
  assert_eq!(mismatch.run, "unreachableFallbackTest");
  assert_eq!(mismatch.step, 5);
  assert_eq!(mismatch.action, "send");
  assert_eq!(mismatch.expected.dropped_no_routees, 1);
  assert_eq!(mismatch.observed.dropped_no_routees, 0);
  assert_eq!(mismatch.observed.last_delivered, 2);
}

#[test]
fn typed_group_router_rejects_routing_unreachable_over_reachable() {
  let mismatch = replay_fixture(include_str!("typed_group_router_routes_unreachable_over_reachable_traces.json"))
    .expect_err("mutant routing unreachable over reachable must diverge");
  assert_eq!(mismatch.run, "unreachableFallbackTest");
  assert_eq!(mismatch.step, 3);
  assert_eq!(mismatch.action, "send");
  assert_eq!(mismatch.expected.last_delivered, 2);
  assert_eq!(mismatch.observed.last_delivered, 0);
}

#[test]
fn typed_group_router_rejects_dropping_initial_messages() {
  let mismatch = replay_fixture(include_str!("typed_group_router_drops_initial_messages_traces.json"))
    .expect_err("mutant dropping initial messages must diverge");
  assert_eq!(mismatch.run, "initialStashAndUnstashTest");
  assert_eq!(mismatch.step, 1);
  assert_eq!(mismatch.action, "send");
  assert_eq!(mismatch.expected.dropped_no_routees, 1);
  assert_eq!(mismatch.observed.dropped_no_routees, 0);
}
