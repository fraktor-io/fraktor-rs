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

//! Contract tests for `SmallestMailboxRoutingLogic` and `SmallestMailboxPool` derived from
//! Pekko v2.0.0 `actor/src/main/scala/org/apache/pekko/routing/SmallestMailbox.scala`.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::selection::SelectedRoutee;
use fraktor_actor_kernel::kernel::routing::{Broadcast, Routee, RoutingLogic, SmallestMailboxRoutingLogic};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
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

struct SelectWhileProcessing {
  peers: Arc<Mutex<Vec<Routee>>>,
  enqueue_before_select: Arc<Mutex<Vec<(ActorRef, usize)>>>,
  selected: Arc<Mutex<Option<Routee>>>,
}

impl Actor for SelectWhileProcessing {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"select") {
      let to_enqueue = self.enqueue_before_select.lock().unwrap().clone();
      for (target, count) in to_enqueue {
        for index in 0..count {
          target.tell(index, context.self_ref());
        }
      }
      let routees = self.peers.lock().unwrap().clone();
      let logic = SmallestMailboxRoutingLogic::new();
      *self.selected.lock().unwrap() = Some(logic.select(&Message::new(0_u32), &routees).into_routee());
    };
    Ok(())
  }
}

struct BroadcastRecorder {
  seen: Arc<Mutex<BTreeSet<String>>>,
}

impl Actor for BroadcastRecorder {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"hello") {
      self.seen.lock().unwrap().insert(context.self_ref().path().to_string());
    };
    Ok(())
  }
}

// Pekko v2.0.0 SmallestMailbox.scala:39, 89
// Pass 1 returns the first idle routee with an empty mailbox (score 0) immediately.
#[test]
fn first_idle_routee_wins_immediately_in_first_pass() {
  let mut system = new_system("SmallestMailboxFirstIdle");
  let queued = system.actor_of(Props::new(|| IgnoringActor));
  let idle_first = system.actor_of(Props::new(|| IgnoringActor));
  let idle_second = system.actor_of(Props::new(|| IgnoringActor));
  system.run_until_idle();

  queued.tell(1_u32, system.dead_letters());

  let routees = [Routee::ActorRef(queued), Routee::ActorRef(idle_first.clone()), Routee::ActorRef(idle_second)];
  let logic = SmallestMailboxRoutingLogic::new();
  assert_eq!(logic.select(&Message::new(0_u32), &routees), SelectedRoutee::One(&Routee::ActorRef(idle_first)));

  system.run_until_idle();
}

// Pekko v2.0.0 SmallestMailbox.scala:40-41, 81-86, 111-118
// A routee currently processing a message with an empty mailbox (score 1) beats an idle
// routee with 2 pending messages (score 2).
#[test]
fn processing_with_empty_mailbox_beats_idle_with_multiple_queued_messages() {
  let mut system = new_system("SmallestMailboxProcessingEmpty");
  let peers = Arc::new(Mutex::new(Vec::new()));
  let enqueue_before_select = Arc::new(Mutex::new(Vec::new()));
  let selected = Arc::new(Mutex::new(None));

  let processing = system.actor_of(Props::new({
    let peers = Arc::clone(&peers);
    let enqueue_before_select = Arc::clone(&enqueue_before_select);
    let selected = Arc::clone(&selected);
    move || SelectWhileProcessing {
      peers: Arc::clone(&peers),
      enqueue_before_select: Arc::clone(&enqueue_before_select),
      selected: Arc::clone(&selected),
    }
  }));
  let queued = system.actor_of(Props::new(|| IgnoringActor));
  system.run_until_idle();

  let dead_letters = system.dead_letters();
  *enqueue_before_select.lock().unwrap() = vec![(queued.clone(), 2)];
  *peers.lock().unwrap() = vec![Routee::ActorRef(queued), Routee::ActorRef(processing.clone())];
  processing.tell("select", dead_letters);
  system.run_until_idle();

  assert_eq!(*selected.lock().unwrap(), Some(Routee::ActorRef(processing)));
}

// Pekko v2.0.0 SmallestMailbox.scala:81-86, 111-118
// An idle routee with 1 queued message (score 1) beats a processing routee with 1 queued
// message (score 2).
#[test]
fn idle_with_one_queued_message_beats_processing_with_one_queued_message() {
  let mut system = new_system("SmallestMailboxProcessingPlusOne");
  let peers = Arc::new(Mutex::new(Vec::new()));
  let enqueue_before_select = Arc::new(Mutex::new(Vec::new()));
  let selected = Arc::new(Mutex::new(None));

  let processing = system.actor_of(Props::new({
    let peers = Arc::clone(&peers);
    let enqueue_before_select = Arc::clone(&enqueue_before_select);
    let selected = Arc::clone(&selected);
    move || SelectWhileProcessing {
      peers: Arc::clone(&peers),
      enqueue_before_select: Arc::clone(&enqueue_before_select),
      selected: Arc::clone(&selected),
    }
  }));
  let queued = system.actor_of(Props::new(|| IgnoringActor));
  system.run_until_idle();

  let dead_letters = system.dead_letters();
  *enqueue_before_select.lock().unwrap() = vec![(queued.clone(), 1)];
  *peers.lock().unwrap() = vec![Routee::ActorRef(processing.clone()), Routee::ActorRef(queued.clone())];
  processing.tell("select", dead_letters.clone());
  processing.tell("backlog", dead_letters);
  system.run_until_idle();

  assert_eq!(*selected.lock().unwrap(), Some(Routee::ActorRef(queued)));
}

// Pekko v2.0.0 SmallestMailbox.scala:90-91
// Strict `<` comparison preserves the earlier routee on equal non-zero scores.
#[test]
fn equal_queue_depths_keep_earlier_routee_deterministically() {
  let mut system = new_system("SmallestMailboxTieBreak");
  let first = system.actor_of(Props::new(|| IgnoringActor));
  let second = system.actor_of(Props::new(|| IgnoringActor));
  system.run_until_idle();

  let dead_letters = system.dead_letters();
  for _ in 0..3 {
    first.tell(1_u32, dead_letters.clone());
    second.tell(1_u32, dead_letters.clone());
  }

  let routees = [Routee::ActorRef(first.clone()), Routee::ActorRef(second)];
  let logic = SmallestMailboxRoutingLogic::default();
  assert_eq!(logic.select(&Message::new(0_u32), &routees), SelectedRoutee::One(&Routee::ActorRef(first)));

  system.run_until_idle();
}

// Pekko v2.0.0 SmallestMailbox.scala:81-89, 111-151
// Non-ActorRefWithCell routees (such as ActorSelectionRoutee) report isSuspended=false,
// isProcessingMessage=false, hasMessages=false, yielding score 0; an earlier idle local
// routee still wins pass 1 first.
#[test]
fn actor_selection_routee_scores_zero_and_loses_only_to_earlier_idle_local_routee() {
  let mut system = new_system("SmallestMailboxSelection");
  let queued = system.actor_of(Props::new(|| IgnoringActor));
  let idle = system.actor_of(Props::new(|| IgnoringActor));
  system.run_until_idle();

  queued.tell(1_u32, system.dead_letters());
  let selection = Routee::ActorSelection(system.actor_selection(&queued.path()));
  let logic = SmallestMailboxRoutingLogic::new();
  let probe = Message::new(0_u32);

  assert_eq!(logic.select(&probe, &[Routee::ActorRef(queued), selection.clone()]), SelectedRoutee::One(&selection));
  assert_eq!(
    logic.select(&probe, &[Routee::ActorRef(idle.clone()), selection]),
    SelectedRoutee::One(&Routee::ActorRef(idle))
  );

  system.run_until_idle();
}

// Pekko v2.0.0 SmallestMailbox.scala:194-215
// `SmallestMailboxPool` delivers `Broadcast` messages to every routee in the pool.
#[test]
fn smallest_mailbox_pool_delivers_broadcast_to_all_routees() {
  let mut system = new_system("SmallestMailboxBroadcast");
  let seen = Arc::new(Mutex::new(BTreeSet::new()));

  let router = system.actor_of(
    Props::new({
      let seen = Arc::clone(&seen);
      move || BroadcastRecorder { seen: Arc::clone(&seen) }
    })
    .with_router(RouterConfig::new(PoolKind::SmallestMailbox, 3)),
  );

  router.tell(Broadcast::new("hello"), system.dead_letters());
  system.run_until_idle();

  assert_eq!(seen.lock().unwrap().len(), 3, "Broadcast must reach all 3 routees");
}
