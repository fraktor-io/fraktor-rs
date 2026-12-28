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
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The options of the typed pool router (#2626) that the ported Pekko specs
//! leave unchecked: the props and the number of its routees, the refused pool
//! size, the random and consistent hashing pools on a running system, and a
//! resumed pool.

use std::{
  any::Any,
  collections::BTreeSet,
  num::NonZeroU32,
  panic::{self, AssertUnwindSafe},
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  context::ActorContext,
  props::{DispatcherSelector, Props},
  routing::Routers,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  behavior_test_kit::{effect::Effect, BehaviorTestKit},
};

fn spawned_props(effects: &[Effect<String>]) -> Vec<Props> {
  effects
    .iter()
    .filter_map(|effect| match effect {
      | Effect::SpawnedAnonymous(spawned) => Some(spawned.props().clone()),
      | _ => None,
    })
    .collect()
}

fn panic_message(payload: Box<dyn Any + Send>) -> String {
  payload
    .downcast_ref::<String>()
    .cloned()
    .or_else(|| payload.downcast_ref::<&str>().map(|message| (*message).to_owned()))
    .expect("a panic with a message")
}

#[test]
fn routees_are_spawned_and_watched_with_the_routee_props() {
  let mut kit = BehaviorTestKit::new(
    Routers::pool(2, Behaviors::empty::<String>()).with_routee_props(DispatcherSelector::blocking()).into(),
  );
  let effects = kit.retrieve_all_effects();
  assert_eq!(spawned_props(&effects), vec![Props::from(DispatcherSelector::blocking()); 2]);
  let watched = effects.iter().filter(|effect| matches!(effect, Effect::Watched(_))).count();
  assert_eq!(watched, 2, "every routee is watched: {effects:?}");
}

#[test]
fn routees_are_spawned_with_empty_props_by_default() {
  let mut kit = BehaviorTestKit::new(Routers::pool(1, Behaviors::empty::<String>()).into());
  assert_eq!(spawned_props(&kit.retrieve_all_effects()), vec![Props::empty()]);
}

#[test]
fn with_pool_size_sets_the_number_of_routees() {
  let mut kit = BehaviorTestKit::new(Routers::pool(1, Behaviors::empty::<String>()).with_pool_size(3).into());
  assert_eq!(spawned_props(&kit.retrieve_all_effects()).len(), 3);
}

#[test]
fn a_pool_size_of_zero_is_refused() {
  let caught = panic::catch_unwind(AssertUnwindSafe(|| {
    drop(Routers::pool(0, Behaviors::empty::<String>()));
  }))
  .expect_err("a pool of 0 routees is refused");
  assert_eq!(panic_message(caught), "pool size must be positive, was 0");

  let caught = panic::catch_unwind(AssertUnwindSafe(|| {
    drop(Routers::pool(1, Behaviors::empty::<String>()).with_pool_size(0));
  }))
  .expect_err("a pool of 0 routees is refused");
  assert_eq!(panic_message(caught), "pool size must be positive, was 0");
}

/// A routee that acknowledges each message with its own reference.
fn acking(probe: ActorRef<(String, ActorRef<String>)>) -> Behavior<String> {
  Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    let probe = probe.clone();
    let self_ref = ctx.self_ref();
    Behaviors::receive_message(move |message: String| {
      probe.tell((message, self_ref.clone()));
      Behaviors::same()
    })
  })
}

#[test]
fn a_consistent_hashing_pool_routes_messages_of_one_key_to_one_routee() {
  let kit = ActorTestKit::new("PoolRouterConsistentHashing");
  let probe = kit.create_test_probe::<(String, ActorRef<String>)>();
  let pool = kit.spawn(
    Routers::pool(4, acking(probe.actor_ref().clone()))
      .with_consistent_hashing_routing(NonZeroU32::new(2).unwrap(), |message: &String| {
        message.split('-').next().unwrap_or_default().to_owned()
      })
      .into(),
  );

  for key in ["a", "b", "c", "d", "e"] {
    for n in 0..4 {
      pool.tell(format!("{key}-{n}"));
    }
    let routees: BTreeSet<String> =
      probe.receive_messages(4).into_iter().map(|(_, routee)| routee.path().to_string()).collect();
    assert_eq!(routees.len(), 1, "messages of key {key} reached {routees:?}");
  }
}

#[test]
fn a_random_pool_routes_every_message_to_one_of_its_routees() {
  let kit = ActorTestKit::new("PoolRouterRandom");
  let probe = kit.create_test_probe::<(String, ActorRef<String>)>();
  let pool = kit.spawn(Routers::pool(3, acking(probe.actor_ref().clone())).with_random_routing().into());

  let mut messages = BTreeSet::new();
  for n in 0..10 {
    pool.tell(format!("message-{n}"));
    let (message, routee) = probe.receive_message();
    assert_eq!(routee.path().parent(), *pool.path(), "{routee:?} is a routee of the pool");
    messages.insert(message);
  }
  assert_eq!(messages, (0..10).map(|n| format!("message-{n}")).collect());
}

#[test]
fn a_resumed_pool_keeps_routing_after_its_hash_key_mapping_failed() {
  let kit = ActorTestKit::new("PoolRouterResume");
  let probe = kit.create_test_probe::<(String, ActorRef<String>)>();
  let pool: Behavior<String> = Routers::pool(2, acking(probe.actor_ref().clone()))
    .with_consistent_hashing_routing(NonZeroU32::new(1).unwrap(), |message: &String| {
      assert!(message != "fail", "the mapping refuses {message}");
      message.clone()
    })
    .into();
  let pool = kit.spawn(Behaviors::supervise(pool).on_failure_any(SupervisorStrategy::resume()));

  pool.tell("fail".to_owned());
  pool.tell("after".to_owned());
  let (message, _) = probe.receive_message();
  assert_eq!(message, "after");
}

#[test]
fn a_child_spawned_before_the_pool_is_one_of_its_routees() {
  let kit = ActorTestKit::new("PoolRouterOtherChild");
  let probe = kit.create_test_probe::<(String, ActorRef<String>)>();
  let reply_to = probe.actor_ref().clone();
  let pool = kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    let _earlier: ActorRef<String> = ctx.spawn(acking(reply_to.clone()), "earlier");
    Routers::pool(2, acking(reply_to.clone())).into()
  }));

  let mut routees = BTreeSet::new();
  for n in 0..3 {
    pool.tell(format!("message-{n}"));
    routees.insert(probe.receive_message().1.path().name().to_owned());
  }
  assert_eq!(routees.len(), 3, "every child of the pool is a routee: {routees:?}");
  assert!(routees.contains("earlier"), "{routees:?}");
}
