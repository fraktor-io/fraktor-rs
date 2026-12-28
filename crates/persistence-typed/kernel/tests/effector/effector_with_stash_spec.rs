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

use std::{any::Any, marker::PhantomData};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  context::ActorContext,
  stash::StashBuffer,
};
use fraktor_persistence_typed_kernel::EventSourcedEffector;

use crate::aggregate_fixture::{
  config, lost_messages, note, run_until_idle, test_kit_with_journal, Answer, Event, HeldJournal, Log, Restartable,
  State,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Order {
  /// These three wait in the stash until it opens.
  Count,
  Fail,
  Panic,
  /// Hands the stash to the next behavior.
  Open,
  /// Opens the stash, but only for the oldest order.
  OpenOne,
  /// Waits in the stash again whenever it is handled.
  Again,
  /// Opens the stash, also from the stash.
  Reopen,
  /// Stops the aggregate.
  Close,
  /// Hands the stash to `same`, once the aggregate no longer stashes.
  OpenToSame,
  /// Keeps a `FailRestart` in the stash, and hands the stash to `same`.
  OpenFailureToSame,
  /// Fails with [`Restartable`].
  FailRestart,
  Persist,
  /// These two wait in the stash until it opens. `Add` persists, and `Read` notes the state.
  Add,
  Read,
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
      | Order::Count | Order::Fail | Order::Panic | Order::Add | Order::Read | Order::Reopen | Order::Close
        if state.stashing =>
      {
        state.stash.stash(order);
        Ok(Behaviors::same())
      },
      | Order::Count => {
        note(&state.log, "counted", state.counted + 1);
        Ok(shop(Shop { counted: state.counted + 1, ..open }))
      },
      | Order::Read => {
        note(&state.log, "read", state.counted);
        note(&state.log, "still stashed", state.stash.size() as u64);
        Ok(Behaviors::same())
      },
      | Order::Add => {
        let after = Shop { counted: state.counted + 1, ..open };
        state.effector.persist_event(ctx, Event(1, PhantomData), move |_, _| {
          note(&after.log, "added", after.counted);
          Ok(shop(after))
        })
      },
      | Order::Fail => Err(ActorError::message("a failing handler")),
      | Order::Panic => panic!("a panicking handler"),
      | Order::Open => state.stash.try_unstash_all(ctx, shop(open)),
      | Order::OpenOne => state.stash.try_unstash(ctx, shop(open), 1, |order| order),
      | Order::Again => {
        note(&state.log, "stashed again", state.counted);
        state.stash.stash(order);
        Ok(Behaviors::same())
      },
      | Order::Reopen => {
        note(&state.log, "reopened", state.counted);
        state.stash.try_unstash_all(ctx, Behaviors::same())
      },
      | Order::Close => Ok(Behaviors::stopped()),
      | Order::OpenToSame => {
        state.stash.stash(Order::Count).stash(Order::Count);
        state.stash.try_unstash_all(ctx, Behaviors::same())
      },
      | Order::OpenFailureToSame => {
        state.stash.stash(Order::FailRestart);
        state.stash.try_unstash_all(ctx, Behaviors::same())
      },
      | Order::FailRestart => Err(ActorError::custom(Restartable)),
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

/// An aggregate that starts with the number of its events, and a shut stash.
fn recovering(log: &Log) -> Behavior<Order> {
  let log = log.clone();
  EventSourcedEffector::behavior(config(), move |_, state: &State, effector| {
    let (counted, stash, log) = (state.0.len() as u64, StashBuffer::new(8), log.clone());
    Ok(shop(Shop { counted, stashing: true, effector, stash, log }))
  })
}

fn entries(log: &Log) -> Vec<String> {
  let entries = log.entries.lock().expect("log");
  entries.iter().map(|entry| format!("{} {}", entry.what, entry.id)).collect()
}

/// Sends `orders` to an aggregate that a failure resumes, and accepts each write.
fn observe(name: &str, orders: &[Order]) -> Vec<String> {
  observe_writes(name, orders, 0)
}

/// Works as [`observe`], and accepts `more` writes at the end.
fn observe_writes(name: &str, orders: &[Order], more: usize) -> Vec<String> {
  let (journal, log) = (HeldJournal::default(), Log::default());
  let kit = test_kit_with_journal(name, &journal);
  let resumed = Behaviors::supervise(recovering(&log)).on_failure_any(SupervisorStrategy::resume());
  let aggregate = kit.spawn(resumed);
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
  for _ in 0..more {
    journal.answer(Answer::Accept);
    run_until_idle(&kit);
  }
  entries(&log)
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

/// Pekko takes the next command from the stash when the write of the one before has ended
/// (`StashManagement.scala:77-105`, `Running.scala:831-833`). Until then it counts against the
/// capacity.
#[test]
fn should_wait_for_the_write_of_an_unstashed_command_before_the_next_one() {
  let orders = [Order::Add, Order::Read, Order::Add, Order::Read, Order::Open];
  let observed = observe_writes("UnstashWhilePersisting", &orders, 2);
  let expected = ["added 1", "read 1", "still stashed 2", "added 2", "read 2", "still stashed 0"];
  assert_eq!(observed, expected);
}

/// The user's stash comes before the commands that arrived during a write
/// (`StashManagement.scala:77-90`).
#[test]
fn should_handle_the_unstashed_commands_before_those_that_arrived_during_the_write() {
  let orders = [Order::Add, Order::Add, Order::Open, Order::Count, Order::Read];
  let observed = observe_writes("UnstashBeforeWaiting", &orders, 2);
  assert_eq!(observed, ["added 1", "added 2", "counted 3", "read 3", "still stashed 0"]);
}

/// `unstashAll` takes as many commands as the stash holds then (`StashManagement.scala:93-97, 162-163`).
#[test]
fn should_leave_a_command_that_is_stashed_again_to_the_next_unstash() {
  let orders = [Order::Again, Order::Count, Order::Open, Order::Again, Order::OpenOne];
  let observed = observe("StashedAgain", &orders);
  assert_eq!(observed, ["stashed again 0", "stashed again 0", "counted 1", "stashed again 1", "stashed again 1"]);
}

/// Another `unstashAll` starts the count again and does not add to it (`StashManagement.scala:162-163`).
#[test]
fn should_take_a_command_once_when_the_stash_is_opened_again_before_the_end() {
  let observed = observe("ReopenedStash", &[Order::Reopen, Order::Again, Order::Count, Order::Open]);
  assert_eq!(observed, ["stashed again 0", "reopened 0", "stashed again 0", "counted 1"]);
}

/// A handler's failure leaves the other commands in the stash, and the next command goes on with
/// them (`Running.scala:303-344`).
#[test]
fn should_go_on_with_the_unstash_after_a_failure_and_a_resume() {
  let orders = [Order::Count, Order::Fail, Order::Count, Order::Read, Order::Open, Order::Persist];
  let observed = observe("ResumeInsideUnstash", &orders);
  assert_eq!(observed, ["counted 1", "fired 1", "counted 2", "read 2", "still stashed 0"]);
}

/// The commands after a failed write are cleared with the aggregate, and after a stop the next one
/// goes to dead letters (`EventSourcedBehaviorImpl.scala:237-242`, `StashManagement.scala:77-90`).
#[test]
fn should_report_one_command_of_the_unstash_after_a_stop_and_none_after_a_failed_write() {
  for (oldest, answer, dead_letters) in
    [(Order::Close, None, &["dead letter"][..]), (Order::Add, Some(Answer::Fail), &[])]
  {
    let (journal, log) = (HeldJournal::default(), Log::default());
    let kit = test_kit_with_journal("UnstashEnds", &journal);
    let lost = lost_messages::<Order>(&kit);
    let aggregate = kit.spawn(recovering(&log));
    run_until_idle(&kit);
    journal.answer(Answer::Accept);
    run_until_idle(&kit);
    for order in [oldest, Order::Read, Order::Read, Order::Open] {
      aggregate.tell(order);
    }
    run_until_idle(&kit);
    if let Some(answer) = answer {
      journal.answer(answer);
      run_until_idle(&kit);
    }
    let classic = aggregate.to_classic().expect("a classic reference");
    assert!(kit.system().classic().is_actor_terminated(&classic), "{oldest:?}");
    assert!(entries(&log).is_empty(), "{oldest:?}");
    assert_eq!(*lost.lock().expect("lost"), dead_letters, "{oldest:?}");
  }
}

/// A supervisor around a persistent actor decides by the type of the handler's failure, also when the
/// command came from the stash (`Supervision.scala:78-79`, `StashBufferImpl.scala:210-212`).
#[test]
fn should_let_a_supervisor_around_the_effector_restart_after_an_unstashed_command_failed() {
  let (journal, log) = (HeldJournal::default(), Log::default());
  let kit = test_kit_with_journal("RestartFromUnstash", &journal);
  let restarted = Behaviors::supervise(recovering(&log)).on_failure::<Restartable>(SupervisorStrategy::restart());
  let aggregate = kit.spawn(restarted);
  run_until_idle(&kit);
  journal.answer(Answer::Accept);
  for order in [Order::Persist, Order::OpenFailureToSame, Order::Persist] {
    aggregate.tell(order);
    run_until_idle(&kit);
    // Ends a write or the recovery after the restart.
    journal.answer(Answer::Accept);
    run_until_idle(&kit);
  }
  assert_eq!(entries(&log), ["fired 0", "fired 1"]);
}

/// `Behaviors::monitor` shows what an interceptor sees. The interceptors around the code that unstashes
/// have seen the message before, also when one of them changes the message type.
#[test]
fn should_show_an_unstashed_message_only_to_the_interceptors_of_the_behavior_that_handles_it() {
  let (journal, log) = (HeldJournal::default(), Log::default());
  let kit = test_kit_with_journal("UnstashInterceptors", &journal);
  let monitor = |what: &'static str| {
    let log = log.clone();
    kit.spawn(Behaviors::receive_message(move |number: u64| {
      note(&log, what, number);
      Behaviors::same()
    }))
  };
  let (outside, inside, handled) = (monitor("outside"), monitor("inside"), log.clone());
  let aggregate = kit.spawn(EventSourcedEffector::behavior(config(), move |_, _, _| {
    let stash = StashBuffer::new(8);
    let (inside, handled) = (inside.clone(), handled.clone());
    let stashing = Behaviors::try_receive(move |ctx: &mut dyn ActorContext<u64>, number: u64| {
      if number > 0 {
        stash.stash(number);
        return Ok(Behaviors::same());
      }
      let handled = handled.clone();
      let handling = Behaviors::receive_message(move |number: u64| {
        note(&handled, "handled", number);
        Behaviors::same()
      });
      stash.try_unstash(ctx, Behaviors::monitor(inside.clone(), handling), 2, |number| number + 10)
    });
    Ok(Behaviors::monitor(outside.clone(), stashing).transform_messages(|Number(number)| Some(number)))
  }));
  run_until_idle(&kit);
  journal.answer(Answer::Accept);
  for number in [1, 2, 0] {
    aggregate.tell(Number(number));
  }
  run_until_idle(&kit);
  let log = log.entries.lock().expect("log");
  let seen = |by: &str| log.iter().filter(|entry| entry.what == by).map(|entry| entry.id).collect::<Vec<_>>();
  assert_eq!((seen("outside"), seen("inside"), seen("handled")), (vec![1, 2, 0], vec![11, 12], vec![11, 12]));
}

/// Keeps numbers in a stash until 0 opens it for `count` of them, each plus 10. The number 11 opens it
/// again for one number, plus 20.
fn opening_again(log: Log, count: usize) -> Behavior<u64> {
  let stash = StashBuffer::new(8);
  Behaviors::try_receive(move |ctx: &mut dyn ActorContext<u64>, number: u64| match number {
    | 0 => stash.try_unstash(ctx, Behaviors::same(), count, |number| number + 10),
    | 1..10 => {
      stash.stash(number);
      Ok(Behaviors::same())
    },
    | number => {
      note(&log, "handled", number);
      let mut left = Vec::new();
      stash.for_each(|number| left.push(*number));
      left.into_iter().for_each(|number| note(&log, "left", number));
      if number == 11 {
        return stash.try_unstash(ctx, Behaviors::same(), 1, |number| number + 20);
      }
      Ok(Behaviors::same())
    },
  })
}

/// Pekko wraps a message when it leaves the stash. The inner unstash takes the next one with its own
/// `wrap`, and the outer one goes on with the rest (`StashBufferImpl.scala:173-215`). An ordinary actor
/// does the same here.
#[test]
fn should_wrap_a_message_once_when_the_stash_is_opened_again_before_it_left() {
  let expected = ["handled 11", "left 2", "left 3", "left 4", "handled 22", "left 3", "left 4", "handled 13", "left 4"];
  for in_effector in [false, true] {
    let (journal, log) = (HeldJournal::default(), Log::default());
    let kit = test_kit_with_journal("WrapOnce", &journal);
    let inner = log.clone();
    let actor = if in_effector {
      kit.spawn(EventSourcedEffector::behavior(config(), move |_, _, _| Ok(opening_again(inner.clone(), 2))))
    } else {
      kit.spawn(opening_again(inner, 2))
    };
    run_until_idle(&kit);
    if in_effector {
      journal.answer(Answer::Accept);
      run_until_idle(&kit);
    }
    for number in [1, 2, 3, 4, 0] {
      actor.tell(number);
      run_until_idle(&kit);
    }
    // The outer unstash asked for two messages, and the inner one for one of the rest.
    assert_eq!(entries(&log), expected, "in an effector: {in_effector}");
  }
}

/// A transformer of `Box<dyn Any + Send>` gets every command, but not the turn of a message that leaves
/// the stash.
#[test]
fn should_unstash_inside_a_transformer_of_every_message() {
  let (journal, log) = (HeldJournal::default(), Log::default());
  let kit = test_kit_with_journal("UnstashAnyMessage", &journal);
  let inner = log.clone();
  let aggregate = kit.spawn(EventSourcedEffector::behavior(config(), move |_, _, _| {
    let to_number = |message: Box<dyn Any + Send>| message.downcast::<u64>().ok().map(|number| *number);
    Ok(opening_again(inner.clone(), 2).transform_messages(to_number))
  }));
  run_until_idle(&kit);
  journal.answer(Answer::Accept);
  for number in [2_u64, 3, 0] {
    aggregate.tell(Box::new(number));
  }
  run_until_idle(&kit);
  assert_eq!(entries(&log), ["handled 12", "left 3", "handled 13"]);
}

#[derive(Clone)]
struct Number(u64);
