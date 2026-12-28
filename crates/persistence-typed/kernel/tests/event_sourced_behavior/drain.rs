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

//! Lifecycle of an actor's user stash under journal supervision.

use crate::effector::{persistence_setup, run_until_idle, test_kit_with_setup, Answer, HeldJournal};
use fraktor_actor_typed_kernel::{
  adapter::typed::TypedActorRefOps,
  behavior::{poison_pill::PoisonPill, Behaviors, SupervisorStrategy},
  eventstream::{DeadLetter, EventStream},
};
use fraktor_persistence_typed_kernel::behavior::{Effect, EventSourcedBehavior};
use fraktor_testkit_typed::ManualTime;
use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

#[test]
fn restart_resumes_only_the_original_tail_before_newer_commands() {
  restart_during_drain(false);
}

#[test]
fn poison_during_recovery_waits_for_the_outstanding_tail() {
  restart_during_drain(true);
}

fn restart_during_drain(poison: bool) {
  let journal = HeldJournal::default();
  let kit = test_kit_with_setup("RestartDrain", ManualTime::config().with_setup(persistence_setup(&journal)));
  let time = ManualTime::from_system(kit.system());
  let log = Arc::new(Mutex::new(Vec::new()));
  let observed = log.clone();
  let passes = Mutex::new(0);
  let delay = Duration::from_secs(1);
  let behavior = EventSourcedBehavior::new(
    "restart",
    0u64,
    move |_, cmd: &u8| -> Effect<String, u64> {
      let n = *cmd;
      let mut pass = passes.lock().unwrap();
      if n == 0 {
        *pass += 1;
        return Effect::unstash_all();
      }
      if *pass == 0 || (*pass == 1 && n == 1) {
        return Effect::stash().into();
      }
      let seen = observed.clone();
      if n == 2 {
        return Effect::persist("2".to_owned()).then_run(move |_| seen.lock().unwrap().push(n)).into();
      }
      Effect::none().then_run(move |_| seen.lock().unwrap().push(n)).into()
    },
    |s, _| s + 1,
  )
  .on_persist_failure(SupervisorStrategy::restart_with_backoff(delay, delay, 0.0));
  let actor = kit.spawn(behavior.into_behavior());
  let answer = |result| {
    run_until_idle(&kit);
    journal.answer(result);
    run_until_idle(&kit);
  };
  answer(Answer::Accept);
  for n in [1, 2, 3, 4, 0] {
    actor.tell(n);
  }
  if !poison {
    actor.tell(5);
  }
  answer(Answer::Fail);
  time.time_passes(delay * 2);
  if poison {
    actor.unsafe_upcast::<PoisonPill>().tell(PoisonPill);
    answer(Answer::Accept);
    assert_eq!(*log.lock().unwrap(), [3, 4]);
    assert!(kit.system().classic().is_actor_terminated(&actor.to_classic().unwrap()));
    return;
  }
  answer(Answer::Accept);
  assert_eq!(*log.lock().unwrap(), [3, 4, 5]);
  actor.tell(0);
  actor.tell(6);
  run_until_idle(&kit);
  assert_eq!(*log.lock().unwrap(), [3, 4, 5, 1, 6]);
}

#[test]
fn stopped_drain_reports_only_the_next_command_without_handling_it() {
  for (stop, expected) in [(0, vec![]), (1, vec![4]), (2, vec![4]), (3, vec![5])] {
    let journal = HeldJournal::default();
    let kit = test_kit_with_setup("StopDrain", ManualTime::config().with_setup(persistence_setup(&journal)));
    let dead = Arc::new(Mutex::new(vec![]));
    let seen = dead.clone();
    let subscriber = kit.spawn(Behaviors::receive_message(move |letter: DeadLetter| {
      if let Some(n) = letter.with_message(|n: &u8| *n) {
        seen.lock().unwrap().push(n);
      }
      Behaviors::same()
    }));
    kit.system().event_stream().tell(EventStream::subscribe(subscriber));
    let replies = Arc::new(Mutex::new(vec![]));
    let log = replies.clone();
    let probe = kit.spawn(Behaviors::receive_message(move |n: u8| {
      log.lock().unwrap().push(n);
      Behaviors::same()
    }));
    let open = Mutex::new(false);
    let actor = kit.spawn(
      EventSourcedBehavior::new(
        "stopping",
        0u64,
        move |_, cmd: &u8| -> Effect<String, u64> {
          let mut released = open.lock().unwrap();
          if *cmd > 3 && !*released {
            return Effect::stash().into();
          }
          *released = true;
          let reply = Effect::reply(probe.clone(), *cmd);
          match *cmd {
            | 1 => reply.then_unstash_all().then_stop().into(),
            | 2 => reply.then_stop().then_unstash_all().into(),
            | 3 => Effect::unstash_all(),
            | _ => reply.then_stop().into(),
          }
        },
        |s, _: &String| s + 1,
      )
      .into_behavior(),
    );
    run_until_idle(&kit);
    journal.answer(Answer::Accept);
    run_until_idle(&kit);
    for n in [4, 5, 6, stop] {
      actor.tell(n);
    }
    run_until_idle(&kit);
    assert!(kit.system().classic().is_actor_terminated(&actor.to_classic().unwrap()));
    assert_eq!(*replies.lock().unwrap(), [if stop == 3 { 4 } else { stop }]);
    assert_eq!(*dead.lock().unwrap(), expected, "command {stop}");
  }
}
