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

//! `ActorContext::current_behavior` inside an effector is the behavior of the aggregate, not the
//! effector around it.

use std::{any::Any, marker::PhantomData, sync::Arc};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, SupervisorStrategy},
  context::ActorContext,
  stash::StashBuffer,
};
use fraktor_persistence_typed::{EffectorError, EventSourcedEffector};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

use crate::aggregate_fixture::{
  config, note, run_until_idle, single_threaded_kit, Answer, Event, HeldJournal, Log, State,
};

/// Every order except the first and the last one goes on with `current_behavior`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Order {
  Count,
  Return,
  /// Returns it from a `setup`.
  SetUp,
  /// Returns it from the callback of a write.
  Persist,
  /// Stashes a `Count`, and hands it to that behavior.
  Unstash,
  Close,
}

/// Goes on with the behavior that runs now.
const GOING_ON: [Order; 4] = [Order::Return, Order::SetUp, Order::Persist, Order::Unstash];

fn counter(effector: EventSourcedEffector<State, Event, Order>, log: Log) -> Behavior<Order> {
  let stash = StashBuffer::new(1);
  Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Order>, order: Order| match order {
    | Order::Count => {
      note(&log, "counted", 1);
      Ok(Behaviors::same())
    },
    | Order::Return => Ok(ctx.current_behavior()),
    | Order::SetUp => Ok(Behaviors::setup(|ctx: &mut dyn ActorContext<Order>| ctx.current_behavior())),
    | Order::Persist => effector.persist_event(ctx, Event(1, PhantomData), |ctx, _| Ok(ctx.current_behavior())),
    | Order::Unstash => {
      stash.stash(Order::Count);
      let current = ctx.current_behavior();
      stash.try_unstash_all(ctx, current)
    },
    | Order::Close => Ok(Behaviors::stopped()),
  })
}

fn resuming(behavior: Behavior<Order>) -> Behavior<Order> {
  Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::resume())
}

struct Shop {
  kit: ActorTestKit,
  journal: HeldJournal,
  log: Log,
}

impl Shop {
  fn new(name: &str) -> Self {
    Self { kit: single_threaded_kit(name), journal: HeldJournal::default(), log: Log::default() }
  }

  /// An aggregate that has not recovered, with `inside` around its behavior.
  fn aggregate(&self, inside: fn(Behavior<Order>) -> Behavior<Order>) -> Behavior<Order> {
    let log = self.log.clone();
    EventSourcedEffector::behavior(config(&self.journal), move |_, _, effector| {
      Ok(inside(counter(effector, log.clone())))
    })
  }

  fn recover<M: Send + 'static>(&self, aggregate: Behavior<M>) -> ActorRef<M> {
    let aggregate = self.kit.spawn(aggregate);
    self.settle();
    aggregate
  }

  /// Runs the system, and lets the journal accept one call.
  fn settle(&self) {
    run_until_idle(&self.kit);
    self.journal.answer(Answer::Accept);
    run_until_idle(&self.kit);
  }

  fn send(&self, aggregate: &ActorRef<Order>, order: Order) {
    aggregate.tell(order);
    run_until_idle(&self.kit);
    if order == Order::Persist {
      self.journal.answer(Answer::Accept);
      run_until_idle(&self.kit);
    }
  }

  fn counted(&self) -> usize {
    self.log.entries.lock().expect("log").len()
  }
}

#[test]
fn should_go_on_with_the_behavior_of_the_aggregate() {
  for inside in [|behavior| behavior, resuming] {
    for order in GOING_ON {
      let shop = Shop::new("CurrentBehavior");
      let aggregate = shop.recover(shop.aggregate(inside));
      shop.send(&aggregate, order);
      let before = shop.counted();
      shop.send(&aggregate, Order::Count);
      assert_eq!(shop.counted(), before + 1, "{order:?}");
      shop.send(&aggregate, Order::Close);
      drop(aggregate);
      assert_eq!(Arc::strong_count(&shop.log), 1, "{order:?} keeps the aggregate alive");
    }
  }
}

/// Outside the effector the messages have another type, so its context cannot name the behavior of the
/// actor.
#[test]
fn should_go_on_with_the_behavior_of_the_aggregate_inside_transform_messages() {
  struct Outer(Order);
  for order in GOING_ON {
    let shop = Shop::new("CurrentBehaviorTransformed");
    let aggregate = shop.recover(shop.aggregate(resuming).transform_messages(|Outer(order)| Some(order)));
    aggregate.tell(Outer(order));
    run_until_idle(&shop.kit);
    if order == Order::Persist {
      shop.settle();
    }
    let before = shop.counted();
    aggregate.tell(Outer(Order::Count));
    run_until_idle(&shop.kit);
    assert_eq!(shop.counted(), before + 1, "{order:?}");
  }
}

/// The effector puts a behavior of its own inside the interceptors for one turn. It must not stay
/// there, or each turn would make the next one deeper.
#[test]
fn should_not_grow_with_each_turn() {
  for order in [Order::Persist, Order::Unstash] {
    let shop = Shop::new("CurrentBehaviorDepth");
    let aggregate = shop.recover(shop.aggregate(resuming));
    for _ in 0..5_000 {
      shop.send(&aggregate, order);
    }
    let before = shop.counted();
    shop.send(&aggregate, Order::Count);
    assert_eq!(shop.counted(), before + 1, "{order:?}");
  }
}

/// Takes every message itself except an [`Order`]. Notes each order that passes.
struct Sieve(Log);

impl BehaviorInterceptor<Box<dyn Any + Send>> for Sieve {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Box<dyn Any + Send>>,
    message: Box<dyn Any + Send>,
    target: &ReceiveTarget<'_, Box<dyn Any + Send>>,
  ) -> Result<PartialReceive<Box<dyn Any + Send>>, ActorError> {
    if !message.is::<Order>() {
      return Ok(PartialReceive::Handled(Behaviors::same()));
    }
    note(&self.0, "passed", 1);
    target.apply(ctx, message)
  }
}

/// An interceptor of every message does not see the callback of a write, and stays around the behavior
/// once. The aggregate of `Box<dyn Any + Send>` also has to tell the answers of
/// its store from its commands, or its recovery would not end.
#[test]
fn should_keep_one_interceptor_that_takes_every_message() {
  let shop = Shop::new("CurrentBehaviorSieve");
  let log = shop.log.clone();
  let aggregate = shop.recover(EventSourcedEffector::behavior(config(&shop.journal), move |_, _, effector| {
    let persisting = Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Box<dyn Any + Send>>, order| match *order
      .downcast::<Order>()
      .expect("an order")
    {
      | Order::Persist => effector.persist_event(ctx, Event(1, PhantomData), |ctx, _| Ok(ctx.current_behavior())),
      | _ => Ok(Behaviors::same()),
    });
    let sieve = log.clone();
    Ok(Behaviors::intercept(move || Sieve(sieve.clone()), persisting))
  }));
  for _ in 0..2 {
    aggregate.tell(Box::new(Order::Persist));
    shop.settle();
  }
  let before = shop.counted();
  aggregate.tell(Box::new(Order::Count));
  run_until_idle(&shop.kit);
  assert_eq!((before, shop.counted()), (2, 3));
}

/// The supervisor inside such an interceptor still handles the failure of a callback. It resumes, so the
/// aggregate fails with an [`EffectorError`] instead of the failure.
#[test]
fn should_give_the_failure_of_a_callback_to_a_supervisor_inside_an_interceptor_of_every_message() {
  let shop = Shop::new("SieveAroundSupervisor");
  let log = shop.log.clone();
  let recovering = EventSourcedEffector::behavior(config(&shop.journal), move |_, _: State, effector| {
    let persisting = Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Box<dyn Any + Send>>, _| {
      effector.persist_event(ctx, Event(1, PhantomData), |_, _| Err(ActorError::message("a failing callback")))
    });
    let resuming: Behavior<Box<dyn Any + Send>> =
      Behaviors::supervise(persisting).on_failure_any(SupervisorStrategy::resume());
    let sieve = log.clone();
    Ok(Behaviors::intercept(move || Sieve(sieve.clone()), resuming))
  });
  // Any other error stops the aggregate.
  let aggregate =
    shop.recover(Behaviors::supervise(recovering).on_failure::<EffectorError>(SupervisorStrategy::resume()));
  aggregate.tell(Box::new(Order::Persist));
  shop.settle();
  let classic = aggregate.to_classic().expect("a classic reference");
  assert!(!shop.kit.system().classic().is_actor_terminated(&classic));
}

/// No behavior runs before the recovery ends, so `current_behavior` is `same`, which cannot be the
/// first one.
#[test]
fn should_fail_when_the_recovery_returns_the_current_behavior() {
  let shop = Shop::new("CurrentBehaviorAtRecovery");
  let recovering: Behavior<Order> =
    EventSourcedEffector::behavior(config(&shop.journal), |ctx, _: State, _: EventSourcedEffector<_, Event, _>| {
      Ok(ctx.current_behavior())
    });
  let aggregate = shop.recover(recovering);
  let classic = aggregate.to_classic().expect("a classic reference");
  assert!(shop.kit.system().classic().is_actor_terminated(&classic));
}
