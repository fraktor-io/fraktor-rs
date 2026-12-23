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

//! An aggregate that also keeps commands in a `StashBuffer` of its own.

use std::marker::PhantomData;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  context::ActorContext,
  stash::StashBuffer,
};
use fraktor_persistence_typed::EventSourcedEffector;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

use crate::aggregate_fixture::{config, note, run_until_idle, Answer, Event, HeldJournal, Log, State};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Order {
  /// These three wait in the stash until it opens.
  Count,
  Fail,
  Panic,
  /// Hands the stash to the next behavior.
  Open,
  /// Hands the stash to `same`, once the aggregate no longer stashes.
  OpenToSame,
  Persist,
}

#[derive(Clone)]
struct Shop {
  /// The number of counted orders.
  counted: u64,
  stashing: bool,
  effector: EventSourcedEffector<State, Event, Order>,
  stash: StashBuffer<Order>,
  log: Log,
}

fn shop(state: Shop) -> Behavior<Order> {
  Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Order>, order: Order| {
    let open = Shop { stashing: false, ..state.clone() };
    match order {
      | Order::Count | Order::Fail | Order::Panic if state.stashing => {
        state.stash.stash(order);
        Ok(Behaviors::same())
      },
      | Order::Count => {
        note(&state.log, "counted", state.counted + 1);
        Ok(shop(Shop { counted: state.counted + 1, ..open }))
      },
      | Order::Fail => Err(ActorError::message("a failing handler")),
      | Order::Panic => panic!("a panicking handler"),
      | Order::Open => state.stash.try_unstash_all(ctx, shop(open)),
      | Order::OpenToSame => {
        state.stash.stash(Order::Count).stash(Order::Count);
        state.stash.try_unstash_all(ctx, Behaviors::same())
      },
      | Order::Persist => {
        let after = state.clone();
        state.effector.persist_event(ctx, Event(1, PhantomData), move |_, _| {
          note(&after.log, "fired", after.counted);
          Ok(shop(after))
        })
      },
    }
  })
}

/// Sends `orders` to an aggregate that a failure resumes, and accepts each write.
fn observe(name: &str, orders: &[Order]) -> Vec<String> {
  let (kit, journal, log) = (ActorTestKit::new(name), HeldJournal::default(), Log::default());
  let shop_log = log.clone();
  let recovering = EventSourcedEffector::behavior(config(&journal), move |_, _, effector| {
    let (stash, log) = (StashBuffer::new(8), shop_log.clone());
    Ok(shop(Shop { counted: 0, stashing: true, effector, stash, log }))
  });
  let aggregate = kit.spawn(Behaviors::supervise(recovering).on_failure_any(SupervisorStrategy::resume()));
  run_until_idle(&kit);
  journal.answer(Answer::Accept);
  run_until_idle(&kit);
  for order in orders {
    aggregate.tell(*order);
    run_until_idle(&kit);
    if *order == Order::Persist {
      journal.answer(Answer::Accept);
      run_until_idle(&kit);
    }
  }
  let log = log.entries.lock().expect("log");
  log.iter().map(|entry| format!("{} {}", entry.what, entry.id)).collect()
}

#[test]
fn should_still_persist_after_an_unstashed_command_failed_and_the_aggregate_resumed() {
  for failure in [Order::Fail, Order::Panic] {
    for before in 0..3 {
      let mut orders = vec![Order::Count; before];
      orders.extend([failure, Order::Open, Order::Persist]);
      let mut expected: Vec<_> = (1..=before).map(|count| format!("counted {count}")).collect();
      expected.push(format!("fired {before}"));
      assert_eq!(observe("ResumeAfterUnstash", &orders), expected, "{failure:?} after {before}");
    }
  }
}

#[test]
fn should_still_persist_after_unstashing_to_same() {
  let observed = observe("UnstashToSame", &[Order::Open, Order::OpenToSame, Order::Persist]);
  assert_eq!(observed, ["counted 1", "counted 2", "fired 2"]);
}
