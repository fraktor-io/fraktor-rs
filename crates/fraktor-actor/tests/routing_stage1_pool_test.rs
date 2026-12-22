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

//! Stage 1 regression tests for issue #269 pool routing (`BroadcastPool`,
//! `RoundRobinPool`, empty-pool `DeadLetter`, `PoisonPill` head delivery,
//! `ReceiveTimeout` / `NotInfluenceReceiveTimeout` routee delivery, routee
//! termination cleanup, and child router creation).

use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxDefinition};
use fraktor_actor_kernel::kernel::actor::receive_timeout::NotInfluenceReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::ActorIdentity;
use fraktor_actor_kernel::kernel::actor::Identify;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::UnhandledMessage;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::Broadcast;

use fraktor_actor_kernel::kernel::actor::dispatch_settings::PushTimeout;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
fn new_system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

struct IgnoringActor;

impl Actor for IgnoringActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct RecordingRoutee {
  seen: Arc<Mutex<Vec<(ActorRef, ActorRef, i32)>>>,
}

impl Actor for RecordingRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&value) = message.downcast_ref::<i32>() {
      self.seen.lock().unwrap().push((context.self_ref(), context.sender(), value));
    };
    Ok(())
  }
}

struct UnhandledCollector {
  events: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for UnhandledCollector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(unhandled) = message.downcast_ref::<UnhandledMessage>() {
      self.events.lock().unwrap().push(unhandled.recipient().clone());
    };
    Ok(())
  }
}

struct DeadLetterCollector {
  payloads: Arc<Mutex<Vec<String>>>,
}

impl Actor for DeadLetterCollector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(dead_letter) = message.downcast_ref::<DeadLetter>() {
      if let Some(&text) = dead_letter.message().downcast_ref::<&'static str>() {
        self.payloads.lock().unwrap().push(text.to_owned());
      }
    };
    Ok(())
  }
}

struct StoppableRoutee {
  seen_numbers: Arc<Mutex<Vec<(String, u32)>>>,
  seen_strings: Arc<Mutex<Vec<(String, String)>>>,
}

impl Actor for StoppableRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let self_path = context.self_ref().path().to_string();
    if let Some(&value) = message.downcast_ref::<u32>() {
      self.seen_numbers.lock().unwrap().push((self_path, value));
      return Ok(());
    }
    if let Some(&command) = message.downcast_ref::<&'static str>() {
      self.seen_strings.lock().unwrap().push((self_path, command.to_owned()));
      if command == "stop-self" {
        let self_ref = context.self_ref();
        context.stop(&self_ref);
      }
    };
    Ok(())
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct QuietPing(u32);

impl NotInfluenceReceiveTimeout for QuietPing {}

struct TimeoutBoundaryRoutee {
  timeouts: Arc<Mutex<Vec<(String, Duration)>>>,
  quiet_pings: Arc<Mutex<Vec<(String, u32)>>>,
}

impl Actor for TimeoutBoundaryRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let self_path = context.self_ref().path().to_string();
    if let Some(timeout) = message.downcast_ref::<ReceiveTimeout>() {
      self.timeouts.lock().unwrap().push((self_path, timeout.timeout()));
      return Ok(());
    }
    if let Some(ping) = message.downcast_ref::<QuietPing>() {
      self.quiet_pings.lock().unwrap().push((self_path, ping.0));
    };
    Ok(())
  }
}

struct ChildRouterParent {
  seen: Arc<Mutex<Vec<(ActorRef, ActorRef, i32)>>>,
  child_out: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for ChildRouterParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let seen = Arc::clone(&self.seen);
    let router_props = Props::new(move || RecordingRoutee { seen: Arc::clone(&seen) })
      .with_router(RouterConfig::new(PoolKind::RoundRobin, 2));
    let child_router = context.actor_of(router_props, "child-router").expect("child router spawns");
    *self.child_out.lock().unwrap() = Some(child_router);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn broadcast_pool_delivers_to_all_routees_preserving_sender_without_unhandled() {
  let mut system = new_system("BroadcastPoolRouting");
  let unhandled = Arc::new(Mutex::new(Vec::new()));
  let unhandled_collector = system.actor_of(Props::new({
    let unhandled = Arc::clone(&unhandled);
    move || UnhandledCollector { events: Arc::clone(&unhandled) }
  }));
  assert!(system.event_stream().subscribe(Some(unhandled_collector), EventClass::of::<UnhandledMessage>()));

  let sender = system.actor_of(Props::new(|| IgnoringActor));
  let seen = Arc::new(Mutex::new(Vec::new()));
  let router = system.actor_of(
    Props::new({
      let seen = Arc::clone(&seen);
      move || RecordingRoutee { seen: Arc::clone(&seen) }
    })
    .with_router(RouterConfig::new(PoolKind::Broadcast, 3)),
  );

  router.tell(101_i32, sender.clone());
  system.run_until_idle();

  let records = seen.lock().unwrap();
  assert_eq!(records.len(), 3, "BroadcastPool(3) must deliver to all 3 routees");
  let distinct_routees: BTreeSet<String> = records.iter().map(|(routee, _, _)| routee.path().to_string()).collect();
  assert_eq!(distinct_routees.len(), 3, "all 3 deliveries must reach distinct routees");
  for (_, observed_sender, payload) in records.iter() {
    assert_eq!(observed_sender, &sender, "routee must observe the original sender");
    assert_eq!(*payload, 101_i32);
  }
  assert!(unhandled.lock().unwrap().is_empty(), "routed message must not emit UnhandledMessage");
}

#[test]
fn round_robin_pool_distributes_messages_in_cyclic_order() {
  let mut system = new_system("RoundRobinPoolRouting");
  let seen = Arc::new(Mutex::new(Vec::new()));
  let router = system.actor_of(
    Props::new({
      let seen = Arc::clone(&seen);
      move || RecordingRoutee { seen: Arc::clone(&seen) }
    })
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 3)),
  );

  let dead_letters = system.dead_letters();
  for seq in 0..6_i32 {
    router.tell(seq, dead_letters.clone());
  }
  system.run_until_idle();

  let records = seen.lock().unwrap();
  assert_eq!(records.len(), 6, "RoundRobinPool(3) must deliver all 6 messages");
  let mut per_routee: BTreeMap<String, Vec<i32>> = BTreeMap::new();
  for (routee, _, seq) in records.iter() {
    per_routee.entry(routee.path().to_string()).or_default().push(*seq);
  }
  assert_eq!(per_routee.len(), 3, "all 3 routees must receive messages");
  let mut buckets: Vec<Vec<i32>> = per_routee.into_values().collect();
  buckets.sort_by_key(|values| values.first().copied().unwrap_or(i32::MAX));
  assert_eq!(buckets, vec![vec![0, 3], vec![1, 4], vec![2, 5]], "messages must cycle across the 3 routees");
}

#[test]
fn empty_pool_routes_normal_messages_to_dead_letters_not_unhandled() {
  let mut system = new_system("EmptyPoolDeadLetters");
  let dead_letters = Arc::new(Mutex::new(Vec::new()));
  let dead_letter_collector = system.actor_of(Props::new({
    let dead_letters = Arc::clone(&dead_letters);
    move || DeadLetterCollector { payloads: Arc::clone(&dead_letters) }
  }));
  assert!(system.event_stream().subscribe(Some(dead_letter_collector), EventClass::of::<DeadLetter>()));

  let unhandled = Arc::new(Mutex::new(Vec::new()));
  let unhandled_collector = system.actor_of(Props::new({
    let unhandled = Arc::clone(&unhandled);
    move || UnhandledCollector { events: Arc::clone(&unhandled) }
  }));
  assert!(system.event_stream().subscribe(Some(unhandled_collector), EventClass::of::<UnhandledMessage>()));

  let rr_empty = system.actor_of(Props::new(|| IgnoringActor).with_router(RouterConfig::new(PoolKind::RoundRobin, 0)));
  let bc_empty = system.actor_of(Props::new(|| IgnoringActor).with_router(RouterConfig::new(PoolKind::Broadcast, 0)));

  let sender = system.dead_letters();
  rr_empty.tell("lost-rr", sender.clone());
  bc_empty.tell("lost-bc", sender);
  system.run_until_idle();

  let mut observed = dead_letters.lock().unwrap().clone();
  observed.sort();
  assert_eq!(
    observed,
    vec!["lost-bc".to_owned(), "lost-rr".to_owned()],
    "empty RoundRobin and Broadcast pools must forward normal messages to deadLetters"
  );
  assert!(unhandled.lock().unwrap().is_empty(), "empty pool delivery must not publish UnhandledMessage");
}

#[test]
fn poison_pill_stops_round_robin_router_head_instead_of_routing_to_one_routee() {
  let mut system = new_system("PoisonPillRouterHead");
  let seen_numbers = Arc::new(Mutex::new(Vec::new()));
  let seen_strings = Arc::new(Mutex::new(Vec::new()));
  let router = system.actor_of(
    Props::new({
      let seen_numbers = Arc::clone(&seen_numbers);
      let seen_strings = Arc::clone(&seen_strings);
      move || StoppableRoutee { seen_numbers: Arc::clone(&seen_numbers), seen_strings: Arc::clone(&seen_strings) }
    })
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 2)),
  );

  let sender = system.dead_letters();
  router.tell(1_u32, sender.clone());
  router.tell(2_u32, sender.clone());
  system.run_until_idle();
  assert_eq!(seen_numbers.lock().unwrap().len(), 2, "both routees must receive traffic before PoisonPill");

  router.tell(PoisonPill, sender);
  system.run_until_idle();

  assert!(
    system.is_actor_terminated(&router),
    "PoisonPill must be delivered to the router head as a management message and terminate the router"
  );
  assert!(
    seen_strings.lock().unwrap().iter().all(|(_, text)| text != "PoisonPill"),
    "PoisonPill must never be delivered to a routee"
  );
}

#[test]
fn receive_timeout_and_not_influence_receive_timeout_are_routed_to_routees() {
  let mut system = new_system("ReceiveTimeoutRoutedToRoutees");
  system.register_not_influence_receive_timeout::<QuietPing>();

  let unhandled = Arc::new(Mutex::new(Vec::new()));
  let unhandled_collector = system.actor_of(Props::new({
    let unhandled = Arc::clone(&unhandled);
    move || UnhandledCollector { events: Arc::clone(&unhandled) }
  }));
  assert!(system.event_stream().subscribe(Some(unhandled_collector), EventClass::of::<UnhandledMessage>()));

  let timeouts = Arc::new(Mutex::new(Vec::new()));
  let quiet_pings = Arc::new(Mutex::new(Vec::new()));
  let router = system.actor_of(
    Props::new({
      let timeouts = Arc::clone(&timeouts);
      let quiet_pings = Arc::clone(&quiet_pings);
      move || TimeoutBoundaryRoutee { timeouts: Arc::clone(&timeouts), quiet_pings: Arc::clone(&quiet_pings) }
    })
    .with_router(RouterConfig::new(PoolKind::Broadcast, 2)),
  );

  let sender = system.dead_letters();
  let expected_timeout = Duration::from_secs(1);
  router.tell(ReceiveTimeout::new(expected_timeout), sender.clone());
  router.tell(QuietPing(7), sender);
  system.run_until_idle();

  let timeout_records = timeouts.lock().unwrap();
  assert_eq!(timeout_records.len(), 2, "ReceiveTimeout is not an AutoReceivedMessage and must reach both routees");
  let timeout_routees: BTreeSet<&str> = timeout_records.iter().map(|(path, _)| path.as_str()).collect();
  assert_eq!(timeout_routees.len(), 2);
  assert!(timeout_records.iter().all(|(_, duration)| *duration == expected_timeout));

  let quiet_records = quiet_pings.lock().unwrap();
  assert_eq!(
    quiet_records.len(),
    2,
    "NotInfluenceReceiveTimeout messages are not AutoReceivedMessage and must reach both routees"
  );
  let quiet_routees: BTreeSet<&str> = quiet_records.iter().map(|(path, _)| path.as_str()).collect();
  assert_eq!(quiet_routees.len(), 2);
  assert!(quiet_records.iter().all(|(_, value)| *value == 7));
  assert!(unhandled.lock().unwrap().is_empty(), "routed timeout messages must not be unhandled at router head");
}

#[test]
fn router_removes_terminated_routee_and_stops_head_when_all_routees_stop() {
  let mut system = new_system("RouterStopsWhenAllRouteesStop");
  let seen_numbers = Arc::new(Mutex::new(Vec::new()));
  let seen_strings = Arc::new(Mutex::new(Vec::new()));
  let router = system.actor_of(
    Props::new({
      let seen_numbers = Arc::clone(&seen_numbers);
      let seen_strings = Arc::clone(&seen_strings);
      move || StoppableRoutee { seen_numbers: Arc::clone(&seen_numbers), seen_strings: Arc::clone(&seen_strings) }
    })
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 2)),
  );

  let sender = system.dead_letters();
  router.tell(1_u32, sender.clone());
  router.tell(2_u32, sender.clone());
  system.run_until_idle();

  let initial_routees: BTreeSet<String> = seen_numbers.lock().unwrap().iter().map(|(path, _)| path.clone()).collect();
  assert_eq!(initial_routees.len(), 2, "both initial routees must receive messages");

  router.tell("stop-self", sender.clone());
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&router), "router head must stay alive while one routee remains");

  seen_numbers.lock().unwrap().clear();
  router.tell(3_u32, sender.clone());
  router.tell(4_u32, sender.clone());
  router.tell(5_u32, sender.clone());
  system.run_until_idle();

  let after_one_stop = seen_numbers.lock().unwrap();
  assert_eq!(after_one_stop.len(), 3, "all subsequent messages must reach the surviving routee");
  let surviving_routees: BTreeSet<&str> = after_one_stop.iter().map(|(path, _)| path.as_str()).collect();
  assert_eq!(surviving_routees.len(), 1, "terminated routee must be removed from the router");
  drop(after_one_stop);

  router.tell("stop-self", sender);
  system.run_until_idle();
  assert!(system.is_actor_terminated(&router), "router head must automatically stop once all routees have terminated");
}

#[test]
fn child_actor_router_spawns_routees_and_routes_messages() {
  let mut system = new_system("ChildActorRouter");
  let seen = Arc::new(Mutex::new(Vec::new()));
  let child_out = Arc::new(Mutex::new(None));
  let _parent = system.actor_of(Props::new({
    let seen = Arc::clone(&seen);
    let child_out = Arc::clone(&child_out);
    move || ChildRouterParent { seen: Arc::clone(&seen), child_out: Arc::clone(&child_out) }
  }));
  system.run_until_idle();

  let child_router = child_out.lock().unwrap().clone().expect("parent must have spawned child router");
  let dead_letters = system.dead_letters();
  for seq in 10..14_i32 {
    child_router.tell(seq, dead_letters.clone());
  }
  system.run_until_idle();

  let records = seen.lock().unwrap();
  assert_eq!(records.len(), 4, "child RoundRobinPool(2) must deliver all 4 messages");
  let mut per_routee: BTreeMap<String, Vec<i32>> = BTreeMap::new();
  for (routee, _, seq) in records.iter() {
    per_routee.entry(routee.path().to_string()).or_default().push(*seq);
  }
  assert_eq!(per_routee.len(), 2, "child router must spawn 2 distinct routees");
  let mut buckets: Vec<Vec<i32>> = per_routee.into_values().collect();
  buckets.sort_by_key(|values| values.first().copied().unwrap_or(i32::MAX));
  assert_eq!(buckets, vec![vec![10, 12], vec![11, 13]], "child router must distribute messages round-robin");
}

struct IdentifyObservingRoutee {
  seen_identify: Arc<Mutex<usize>>,
}

impl Actor for IdentifyObservingRoutee {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Identify>() {
      *self.seen_identify.lock().unwrap() += 1;
    };
    Ok(())
  }
}

#[test]
fn broadcast_envelope_unwraps_and_delivers_to_all_round_robin_routees() {
  let mut system = new_system("BroadcastEnvelopeRoundRobin");
  let sender = system.actor_of(Props::new(|| IgnoringActor));
  let seen = Arc::new(Mutex::new(Vec::new()));
  let router = system.actor_of(
    Props::new({
      let seen = Arc::clone(&seen);
      move || RecordingRoutee { seen: Arc::clone(&seen) }
    })
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 3)),
  );

  router.tell(Broadcast::new(77_i32), sender.clone());
  system.run_until_idle();

  let records = seen.lock().unwrap();
  assert_eq!(records.len(), 3, "Broadcast envelope must unwrap and deliver to all 3 RoundRobin routees");
  let distinct_routees: BTreeSet<String> = records.iter().map(|(routee, _, _)| routee.path().to_string()).collect();
  assert_eq!(distinct_routees.len(), 3, "all 3 deliveries must reach distinct routees");
  for (_, observed_sender, payload) in records.iter() {
    assert_eq!(observed_sender, &sender, "Broadcast envelope delivery must preserve original sender");
    assert_eq!(*payload, 77_i32);
  }
}

#[test]
fn broadcast_envelope_on_empty_pool_is_silently_dropped_without_dead_letter() {
  let mut system = new_system("BroadcastEnvelopeEmptyPool");
  let dead_letters = Arc::new(Mutex::new(Vec::new()));
  let dead_letter_collector = system.actor_of(Props::new({
    let dead_letters = Arc::clone(&dead_letters);
    move || DeadLetterCollector { payloads: Arc::clone(&dead_letters) }
  }));
  assert!(system.event_stream().subscribe(Some(dead_letter_collector), EventClass::of::<DeadLetter>()));

  let unhandled = Arc::new(Mutex::new(Vec::new()));
  let unhandled_collector = system.actor_of(Props::new({
    let unhandled = Arc::clone(&unhandled);
    move || UnhandledCollector { events: Arc::clone(&unhandled) }
  }));
  assert!(system.event_stream().subscribe(Some(unhandled_collector), EventClass::of::<UnhandledMessage>()));

  let rr_empty = system.actor_of(Props::new(|| IgnoringActor).with_router(RouterConfig::new(PoolKind::RoundRobin, 0)));
  let bc_empty = system.actor_of(Props::new(|| IgnoringActor).with_router(RouterConfig::new(PoolKind::Broadcast, 0)));

  let sender = system.dead_letters();
  rr_empty.tell(Broadcast::new("dropped-rr"), sender.clone());
  bc_empty.tell(Broadcast::new("dropped-bc"), sender);
  system.run_until_idle();

  assert!(
    dead_letters.lock().unwrap().is_empty(),
    "Broadcast envelope on an empty pool must be silently dropped, not forwarded to deadLetters"
  );
  assert!(
    unhandled.lock().unwrap().is_empty(),
    "Broadcast envelope on an empty pool must not publish UnhandledMessage"
  );
}

#[test]
fn identify_is_delivered_to_router_head_and_not_routed_to_routees() {
  let mut system = new_system("IdentifyRouterHead");
  let unhandled = Arc::new(Mutex::new(Vec::new()));
  let unhandled_collector = system.actor_of(Props::new({
    let unhandled = Arc::clone(&unhandled);
    move || UnhandledCollector { events: Arc::clone(&unhandled) }
  }));
  assert!(system.event_stream().subscribe(Some(unhandled_collector), EventClass::of::<UnhandledMessage>()));

  let seen_identify = Arc::new(Mutex::new(0_usize));
  let router = system.actor_of(
    Props::new({
      let seen_identify = Arc::clone(&seen_identify);
      move || IdentifyObservingRoutee { seen_identify: Arc::clone(&seen_identify) }
    })
    .with_router(RouterConfig::new(PoolKind::Broadcast, 2)),
  );

  let replies = Arc::new(Mutex::new(Vec::new()));
  let reply_sink = Arc::clone(&replies);
  let probe = system.function_ref("identify-router-head-probe", move |sender: Option<&ActorRef>, message: Message| {
    if let Some(identity) = message.downcast_ref::<ActorIdentity>() {
      let id = *identity.correlation_id().downcast_ref::<u32>().expect("correlation id is u32");
      reply_sink.lock().unwrap().push((
        sender.cloned().expect("an ActorIdentity carries its sender"),
        id,
        identity.actor_ref().cloned(),
      ));
    }
  });

  router.tell(Identify::new(123_u32), probe);
  system.run_until_idle();

  assert_eq!(*seen_identify.lock().unwrap(), 0, "Identify is an AutoReceivedMessage and must never reach routees");
  assert!(unhandled.lock().unwrap().is_empty(), "Identify must be auto-answered by the router head");
  assert_eq!(
    replies.lock().unwrap().as_slice(),
    &[(router.clone(), 123_u32, Some(router))],
    "router head must auto-reply ActorIdentity(123, Some(router))"
  );
}

#[test]
fn router_head_on_bounded_dispatcher_dead_letters_overflowing_management_messages() {
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("bounded-head", MailboxDefinition::bounded(1, 0).with_push_timeout(PushTimeout::ZERO));
  let setup = ActorSystemSetup::empty().with_setup(settings);
  let mut system = ActorSystem::with_setup("BoundedRouterHead", Arc::new(ChannelBoundary::new()), setup);

  let dead_letter_count = Arc::new(Mutex::new(0_usize));
  let dead_letter_sink = Arc::clone(&dead_letter_count);
  let collector = system.function_ref("bounded-head-dead-letters", move |_: Option<&ActorRef>, message: Message| {
    if message.is::<DeadLetter>() {
      *dead_letter_sink.lock().unwrap() += 1;
    }
  });
  assert!(system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>()));

  let replies = Arc::new(Mutex::new(Vec::new()));
  let reply_sink = Arc::clone(&replies);
  let probe = system.function_ref("bounded-head-identify-probe", move |sender: Option<&ActorRef>, message: Message| {
    if let Some(identity) = message.downcast_ref::<ActorIdentity>() {
      let id = *identity.correlation_id().downcast_ref::<u32>().expect("correlation id is u32");
      reply_sink.lock().unwrap().push((
        sender.cloned().expect("an ActorIdentity carries its sender"),
        id,
        identity.actor_ref().cloned(),
      ));
    }
  });

  let router = system.actor_of(
    Props::new(|| IgnoringActor)
      .with_router(RouterConfig::new(PoolKind::RoundRobin, 2).with_router_dispatcher("bounded-head")),
  );

  router.tell(Identify::new(1_u32), probe.clone());
  router.tell(Identify::new(2_u32), probe.clone());
  router.tell(Identify::new(3_u32), probe);
  system.run_until_idle();

  let dead_letters = system.dead_letters();
  assert_eq!(
    *dead_letter_count.lock().unwrap(),
    0,
    "overflowing Identify routed to dead letters must reply ActorIdentity(_, None) without publishing DeadLetter"
  );
  assert_eq!(
    replies.lock().unwrap().as_slice(),
    &[
      (dead_letters.clone(), 2_u32, None),
      (dead_letters, 3_u32, None),
      (router.clone(), 1_u32, Some(router)),
    ],
    "overflowing Identify messages on a bounded router head mailbox must be routed to dead letters as ActorIdentity(_, None)"
  );
}
