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

//! Ports of Pekko v2.0.0
//! `actor-tests/src/test/scala/org/apache/pekko/routing/SmallestMailboxSpec.scala`.
//!
//! The original blocks the busy routee on a latch in its own thread while
//! the test thread sends the next messages. A system runs its actors on
//! the calling thread, so the busy routee sends the next messages itself
//! while it handles the busy message: it is processing and has a message
//! of its own queued, as the original's busy routee is. The tests after
//! the ported case check the routing logic and the empty pool, which the
//! original does not.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::selection::SelectedRoutee;
use fraktor_actor_kernel::kernel::routing::{Routee, RoutingLogic, SmallestMailboxRoutingLogic};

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

struct ForwardWhileProcessingRoutee {
  router: Arc<Mutex<Option<ActorRef>>>,
  forward_targets: Arc<Mutex<Vec<(ActorRef, ActorRef)>>>,
}

impl Actor for ForwardWhileProcessingRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"trigger-idle") {
      let router = self.router.lock().unwrap().clone().expect("router must be stored");
      let self_ref = context.self_ref();
      // While this routee is actively processing (score 1) and the other two
      // routees are idle (score 0), both follow-up messages must go to the two
      // idle routees.
      for _ in 0..2 {
        router.tell(self_ref.clone(), self_ref.clone());
      }
      return Ok(());
    }
    if message.downcast_ref::<&'static str>() == Some(&"trigger-busy") {
      let router = self.router.lock().unwrap().clone().expect("router must be stored");
      let self_ref = context.self_ref();
      // Processing (1) + 1 queued self-message (1) = score 2, so 4 follow-up
      // messages must all land on the other two routees (scores 0, 0, 1, 1).
      self_ref.tell("busy-backlog", self_ref.clone());
      for _ in 0..4 {
        router.tell(self_ref.clone(), self_ref.clone());
      }
      return Ok(());
    }
    if let Some(origin) = message.downcast_ref::<ActorRef>() {
      self.forward_targets.lock().unwrap().push((origin.clone(), context.self_ref()));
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

type UsedActors = Arc<Mutex<BTreeMap<u32, String>>>;

/// The original's routee. `(busy, receivedLatch)` becomes `Busy`, and
/// `(msg: Int, receivedLatch)` becomes the number itself.
struct Busy {
  router: ActorRef,
}

struct UsedActorRoutee {
  used_actors: UsedActors,
}

impl Actor for UsedActorRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let path = context.self_ref().path().to_string();
    if let Some(busy) = message.downcast_ref::<Busy>() {
      self.used_actors.lock().unwrap().insert(0, path);
      let self_ref = context.self_ref();
      context.tell(&self_ref, "another in busy mailbox");
      // While busy, the routee stands for the original's test thread.
      for msg in 1..=3_u32 {
        busy.router.tell(msg, context.self_ref());
      }
    } else if let Some(&msg) = message.downcast_ref::<u32>() {
      self.used_actors.lock().unwrap().insert(msg, path);
    };
    Ok(())
  }
}

/// Sends the busy message through a pool of three of `pool` and returns
/// who received the busy message and the three after it.
fn used_actors(pool: PoolKind) -> BTreeMap<u32, String> {
  let mut system = new_system("SmallestMailboxSpec");
  let used_actors = UsedActors::default();
  let router = system.actor_of(
    Props::new({
      let used_actors = Arc::clone(&used_actors);
      move || UsedActorRoutee { used_actors: Arc::clone(&used_actors) }
    })
    .with_router(RouterConfig::new(pool, 3)),
  );
  system.run_until_idle();
  router.tell(Busy { router: router.clone() }, system.dead_letters());
  system.run_until_idle();
  let used = used_actors.lock().unwrap().clone();
  used
}

// --- "smallest mailbox pool" ---
#[test]
fn deliver_messages_to_idle_actor() {
  let used = used_actors(PoolKind::SmallestMailbox);
  let busy_path = used.get(&0).expect("the busy routee is recorded");
  for msg in 1..=3 {
    let path = used.get(&msg).expect("the message is delivered");
    assert_ne!(path, busy_path, "message {msg} went to the busy routee: {used:?}");
  }
}

/// A round robin pool sends the third message to the busy routee, so the
/// observation of the case tells the smallest mailbox apart.
#[test]
fn a_round_robin_pool_sends_to_the_busy_routee() {
  let used = used_actors(PoolKind::RoundRobin);
  assert_eq!(used.get(&3), used.get(&0), "{used:?}");
}

#[test]
fn smallest_mailbox_routing_logic_returns_no_routee_for_empty_slice() {
  let logic = SmallestMailboxRoutingLogic::new();
  let message = Message::new(1_u32);
  assert_eq!(logic.select(&message, &[]), SelectedRoutee::None);
}

#[test]
fn smallest_mailbox_pool_avoids_currently_processing_routee() {
  let mut system = new_system("SmallestMailboxProcessing");
  let router_slot = Arc::new(Mutex::new(None));
  let forward_targets = Arc::new(Mutex::new(Vec::new()));

  let router = system.actor_of(
    Props::new({
      let router_slot = Arc::clone(&router_slot);
      let forward_targets = Arc::clone(&forward_targets);
      move || ForwardWhileProcessingRoutee {
        router: Arc::clone(&router_slot),
        forward_targets: Arc::clone(&forward_targets),
      }
    })
    .with_router(RouterConfig::new(PoolKind::SmallestMailbox, 3)),
  );
  *router_slot.lock().unwrap() = Some(router.clone());

  router.tell("trigger-idle", system.dead_letters());
  system.run_until_idle();

  {
    let records = forward_targets.lock().unwrap();
    assert_eq!(records.len(), 2, "both follow-up messages must be delivered");
    let mut recipients = BTreeSet::new();
    for (origin, recipient) in records.iter() {
      assert_ne!(origin, recipient, "currently processing routee must not be chosen while idle routees are available");
      recipients.insert(recipient.path().to_string());
    }
    assert_eq!(recipients.len(), 2, "both idle routees must each receive one message");
  }

  forward_targets.lock().unwrap().clear();
  router.tell("trigger-busy", system.dead_letters());
  system.run_until_idle();

  let records = forward_targets.lock().unwrap();
  assert_eq!(records.len(), 4, "all 4 follow-up messages must be delivered");
  for (origin, recipient) in records.iter() {
    assert_ne!(origin, recipient, "busy processing routee with backlog must not be chosen over lighter routees");
  }
}

#[test]
fn smallest_mailbox_logic_selects_routee_with_fewest_queued_messages_in_second_pass() {
  let mut system = new_system("SmallestMailboxQueueDepth");
  let a = system.actor_of(Props::new(|| IgnoringActor));
  let b = system.actor_of(Props::new(|| IgnoringActor));
  let c = system.actor_of(Props::new(|| IgnoringActor));
  system.run_until_idle();

  let dead_letters = system.dead_letters();
  for _ in 0..5 {
    a.tell(1_u32, dead_letters.clone());
  }
  b.tell(1_u32, dead_letters.clone());
  for _ in 0..3 {
    c.tell(1_u32, dead_letters.clone());
  }

  let routees = [Routee::ActorRef(a), Routee::ActorRef(b.clone()), Routee::ActorRef(c.clone())];
  let logic = SmallestMailboxRoutingLogic::new();
  let probe = Message::new(99_u32);

  assert_eq!(
    logic.select(&probe, &routees),
    SelectedRoutee::One(&Routee::ActorRef(b.clone())),
    "second pass must select the routee with the smallest queue depth (1 < 3 < 5)"
  );

  for _ in 0..10 {
    b.tell(2_u32, dead_letters.clone());
  }
  assert_eq!(
    logic.select(&probe, &routees),
    SelectedRoutee::One(&Routee::ActorRef(c)),
    "after b accumulates more messages, c (3 < 5 < 11) must be selected"
  );

  system.run_until_idle();
}

/// Pekko v2.0.0 swaps a stopped actor's mailbox for the dead-letter mailbox
/// (`AbstractDispatcher.scala:282`), which holds no message, processes none
/// and is not suspended, so the stopped routee scores 0 and wins at once
/// (`SmallestMailbox.scala:89`) before the terminated check of `:74`.
#[test]
fn smallest_mailbox_logic_selects_a_terminated_routee_that_comes_first() {
  let mut system = new_system("SmallestMailboxTerminated");
  let a = system.actor_of(Props::new(|| IgnoringActor));
  let b = system.actor_of(Props::new(|| IgnoringActor));
  let c = system.actor_of(Props::new(|| IgnoringActor));
  system.run_until_idle();

  system.stop(&a);
  system.run_until_idle();

  let dead_letters = system.dead_letters();
  for _ in 0..4 {
    b.tell(1_u32, dead_letters.clone());
  }
  for _ in 0..6 {
    c.tell(1_u32, dead_letters.clone());
  }

  let routees = [Routee::ActorRef(a.clone()), Routee::ActorRef(b.clone()), Routee::ActorRef(c.clone())];
  let logic = SmallestMailboxRoutingLogic::new();
  let probe = Message::new(7_u32);

  assert_eq!(
    logic.select(&probe, &routees),
    SelectedRoutee::One(&Routee::ActorRef(a.clone())),
    "a terminated routee scores 0 and wins over live routees with queued messages"
  );

  system.stop(&b);
  system.stop(&c);
  system.run_until_idle();

  for _ in 0..64 {
    assert_eq!(
      logic.select(&probe, &routees),
      SelectedRoutee::One(&Routee::ActorRef(a.clone())),
      "when every routee is terminated, the first one scores 0 and wins every time"
    );
  }
}

#[test]
fn empty_smallest_mailbox_pool_routes_to_dead_letters() {
  let mut system = new_system("SmallestMailboxEmpty");
  let dead_letters = Arc::new(Mutex::new(Vec::new()));
  let collector = system.actor_of(Props::new({
    let dead_letters = Arc::clone(&dead_letters);
    move || DeadLetterCollector { payloads: Arc::clone(&dead_letters) }
  }));
  assert!(system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>()));

  let router =
    system.actor_of(Props::new(|| IgnoringActor).with_router(RouterConfig::new(PoolKind::SmallestMailbox, 0)));

  router.tell("lost-smallest", system.dead_letters());
  system.run_until_idle();

  assert_eq!(*dead_letters.lock().unwrap(), vec!["lost-smallest".to_owned()]);
}
