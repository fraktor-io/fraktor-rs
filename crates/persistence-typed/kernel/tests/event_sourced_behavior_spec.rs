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

//! Command effects over the real journal and recovery permitter.
#[expect(dead_code, reason = "The standalone suite uses a subset of the shared effector test harness")]
mod effector {
  mod aggregate_fixture;
  mod threadless_boundary;

  pub(crate) use aggregate_fixture::{
    lost_messages, persistence_setup, run_until_idle, test_kit_with_setup, Answer, HeldJournal, TestKit,
  };
  pub(crate) use threadless_boundary::ThreadlessBoundary;
}

use effector as threadless_boundary;
use effector::{lost_messages, persistence_setup, run_until_idle, test_kit_with_setup, Answer, HeldJournal, TestKit};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{poison_pill::PoisonPill, BackoffSupervisorStrategy, Behavior, Behaviors, SupervisorStrategy},
};
use fraktor_persistence_domain::event_sourcing::Recovery;
use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_typed_domain::event_sourcing::RetentionCriteria;
use fraktor_persistence_typed_kernel::behavior::{Effect, EventSourcedBehavior, ReplyEffect, ReplyEffectWithStop};
use fraktor_persistence_typed_kernel::signal::{EffectorSignal, EventSourcedSignal};
use fraktor_testkit_typed::ManualTime;
use std::{
  num::NonZeroU64,
  sync::{Arc, Mutex},
  time::Duration,
};

fn system() -> (TestKit, HeldJournal) {
  let journal = HeldJournal::default();
  let kit = test_kit_with_setup("EffectSpec", ManualTime::config().with_setup(persistence_setup(&journal)));
  (kit, journal)
}

fn answer(kit: &TestKit, journal: &HeldJournal, result: Answer) {
  run_until_idle(kit);
  journal.answer(result);
  run_until_idle(kit);
}

fn probe(kit: &TestKit) -> (ActorRef<String>, Arc<Mutex<Vec<String>>>) {
  let log = Arc::new(Mutex::new(vec![]));
  let out = log.clone();
  let actor = kit.spawn(Behaviors::receive_message(move |m| {
    out.lock().unwrap().push(m);
    Behaviors::same()
  }));
  (actor, log)
}

const APPEND: fn(String, &String) -> String = |mut state, event| {
  state.push_str(event);
  state
};

fn stopping(
  effect: impl Fn(ActorRef<String>) -> ReplyEffectWithStop<String, String> + Send + Sync + 'static,
  expected: &[&str],
  persist: bool,
) {
  let (kit, journal) = system();
  let (target, log) = probe(&kit);
  let behavior = EventSourcedBehavior::with_enforced_replies(
    "reply",
    String::new(),
    move |_, to: &ActorRef<String>| effect(to.clone()).then_stop(),
    APPEND,
  );
  let actor = kit.spawn(behavior.into_behavior());
  actor.tell(target);
  answer(&kit, &journal, Answer::Accept);
  if persist {
    assert!(log.lock().unwrap().is_empty());
    answer(&kit, &journal, Answer::Accept);
  }
  assert_eq!(*log.lock().unwrap(), expected);
  assert!(kit.system().classic().is_actor_terminated(&actor.to_classic().unwrap()));
}

#[test]
fn persist_then_reply_then_stop() {
  stopping(|to| Effect::persist("1".into()).then_reply(to, String::clone), &["1"], true);
}
#[test]
fn immediate_reply_then_stop() {
  stopping(|to| Effect::reply(to, "42".into()), &["42"], false);
}
#[test]
fn unstash_preserves_stop() {
  stopping(|to| Effect::reply(to, "42".into()).then_unstash_all(), &["42"], false);
}
#[test]
fn generic_unstash_retains_stop() {
  fn release<E, S>(e: ReplyEffectWithStop<E, S>) -> ReplyEffectWithStop<E, S> {
    e.then_unstash_all()
  }
  stopping(|to| release(Effect::reply(to, "42".into())), &["42"], false);
}
// The corresponding forbidden calls are compile-fail examples on Effect::stash and ReplyEffect.
#[test]
fn stashed_command_can_unstash_without_stopping() {
  let (kit, journal) = system();
  let (to, log) = probe(&kit);
  let first = Mutex::new(true);
  let actor = kit.spawn(
    EventSourcedBehavior::with_enforced_replies(
      "requeue",
      String::new(),
      move |_, _: &()| -> ReplyEffect<String, String> {
        let mut waiting = first.lock().unwrap();
        if *waiting {
          *waiting = false;
          Effect::stash().then_unstash_all()
        } else {
          Effect::reply(to.clone(), "released".to_owned()).into()
        }
      },
      APPEND,
    )
    .into_behavior(),
  );
  answer(&kit, &journal, Answer::Accept);
  actor.tell(());
  run_until_idle(&kit);
  assert_eq!(*log.lock().unwrap(), ["released"]);
  assert!(!kit.system().classic().is_actor_terminated(&actor.to_classic().unwrap()));
}

#[test]
fn narrowed_reply_type_permits_another_command() {
  fn release(e: ReplyEffect<String, String>) -> ReplyEffect<String, String> {
    e.then_unstash_all()
  }
  let (kit, journal) = system();
  let (to, log) = probe(&kit);
  let actor = kit.spawn(
    EventSourcedBehavior::with_enforced_replies(
      "narrow",
      String::new(),
      move |_, send: &bool| {
        if *send {
          release(Effect::reply(to.clone(), "still running".to_owned()).into())
        } else {
          release(Effect::no_reply().into())
        }
      },
      APPEND,
    )
    .into_behavior(),
  );
  answer(&kit, &journal, Answer::Accept);
  actor.tell(false);
  actor.tell(true);
  run_until_idle(&kit);
  assert_eq!(*log.lock().unwrap(), ["still running"]);
}

#[test]
fn explicit_no_reply_then_stop() {
  stopping(|_| Effect::no_reply(), &[], false);
}

#[derive(Clone, Copy)]
enum Count {
  Add,
  Later,
  Read,
}

fn counter(kit: &TestKit, to: ActorRef<String>) -> ActorRef<Count> {
  kit.spawn(Behaviors::setup(move |ctx| {
    let target = to.clone();
    let me = ctx.self_ref();
    EventSourcedBehavior::with_enforced_replies(
      "count",
      String::new(),
      move |s: &String, m: &Count| -> ReplyEffect<String, String> {
        match m {
          | Count::Add => Effect::persist("1".into()).then_reply(target.clone(), String::clone).into(),
          | Count::Later => {
            let me = me.clone();
            Effect::persist("1".into()).then_run(move |_| me.tell(Count::Read)).then_no_reply().into()
          },
          | Count::Read => Effect::reply(target.clone(), s.clone()).into(),
        }
      },
      APPEND,
    )
    .into_behavior()
  }))
}

#[test]
fn persist_an_event_then_reply() {
  let (kit, journal) = system();
  let (to, log) = probe(&kit);
  let actor = counter(&kit, to);
  answer(&kit, &journal, Answer::Accept);
  for _ in 0..3 {
    actor.tell(Count::Add);
  }
  for n in 0..3 {
    assert_eq!(log.lock().unwrap().len(), n);
    answer(&kit, &journal, Answer::Accept);
  }
  assert_eq!(*log.lock().unwrap(), ["1", "11", "111"]);
}

#[test]
fn persist_then_reply_later() {
  let (kit, journal) = system();
  let (to, log) = probe(&kit);
  let actor = counter(&kit, to);
  actor.tell(Count::Later);
  answer(&kit, &journal, Answer::Accept);
  assert!(log.lock().unwrap().is_empty());
  answer(&kit, &journal, Answer::Accept);
  assert_eq!(*log.lock().unwrap(), ["1"]);
}

#[test]
fn reply_to_query_after_write() {
  let (kit, journal) = system();
  let (to, log) = probe(&kit);
  let actor = counter(&kit, to);
  actor.tell(Count::Add);
  actor.tell(Count::Read);
  answer(&kit, &journal, Answer::Accept);
  answer(&kit, &journal, Answer::Accept);
  assert_eq!(*log.lock().unwrap(), ["1", "1"]);
  assert_eq!(journal.stored_ids(), [1]);
}

#[test]
fn unhandled_and_empty_batches_run_callbacks_in_order() {
  let (kit, journal) = system();
  let lost = lost_messages::<bool>(&kit);
  let (to, log) = probe(&kit);
  let actor = kit.spawn(
    EventSourcedBehavior::new(
      "reads",
      String::new(),
      move |_, report: &bool| {
        let a = to.clone();
        let b = to.clone();
        let base = if *report { Effect::unhandled() } else { Effect::persist_all(vec![]) };
        assert!(base.events().is_empty());
        base.then_run(move |_| a.tell("first".into())).then_run(move |_| b.tell("second".into()))
      },
      APPEND,
    )
    .into_behavior(),
  );
  answer(&kit, &journal, Answer::Accept);
  actor.tell(true);
  actor.tell(false);
  run_until_idle(&kit);
  assert_eq!(*lost.lock().unwrap(), ["unhandled"]);
  assert_eq!(*log.lock().unwrap(), ["first", "second", "first", "second"]);
  assert!(!journal.is_waiting());
}

#[test]
fn recovery_and_retention_deliver_signals_before_the_continuation() {
  let (kit, journal) = system();
  let (to, log) = probe(&kit);
  let signals = to.clone();
  let behavior = EventSourcedBehavior::new(
    "retention",
    String::new(),
    move |_, write: &bool| -> Effect<String, String> {
      if *write {
        Effect::persist("4".into()).then_reply(to.clone(), String::clone).then_stop().into()
      } else {
        Effect::stop().into()
      }
    },
    APPEND,
  )
  .with_recovery(Recovery::Default)
  .with_journal_plugin_id(PersistencePluginId::new("held").unwrap())
  .with_snapshot_plugin_id(PersistencePluginId::new("pekko.persistence.no-snapshot-store").unwrap())
  .with_retention(RetentionCriteria::snapshot_every(1, 2, false).unwrap())
  .receive_signal(move |s, signal, _| {
    match signal {
      | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => signals.tell(format!("recovered {s}")),
      | EffectorSignal::Persistence(EventSourcedSignal::SnapshotFailed { .. }) => {
        signals.tell(format!("snapshot failed {s}"))
      },
      | _ => return Ok(false),
    }
    Ok(true)
  });
  assert_eq!(behavior.persistence_id(), "retention");
  let template = behavior.into_behavior();
  let actor = kit.spawn(template.clone());
  actor.tell(true);
  answer(&kit, &journal, Answer::Accept);
  answer(&kit, &journal, Answer::Accept);
  assert_eq!(*log.lock().unwrap(), ["recovered ", "snapshot failed 4", "4"]);
  let next = kit.spawn(template);
  next.tell(false);
  answer(&kit, &journal, Answer::Accept);
  assert_eq!(&log.lock().unwrap()[3], "recovered 4");
}

#[test]
fn user_stash_survives_failed_write_and_drains_after_success() {
  let (kit, journal) = system();
  let time = ManualTime::from_system(kit.system());
  let (to, log) = probe(&kit);
  let delay = Duration::from_secs(1);
  let actor = kit.spawn(
    EventSourcedBehavior::new(
      "backoff",
      String::new(),
      move |s: &String, m: &u8| -> Effect<String, String> {
        match *m {
          | 0 => Effect::persist("1".into()).then_unstash_all(),
          | _ if s.is_empty() => Effect::stash().into(),
          | n => Effect::reply(to.clone(), format!("{n}:{s}")).into(),
        }
      },
      APPEND,
    )
    .on_persist_failure(SupervisorStrategy::restart_with_backoff(delay, delay, 0.0))
    .into_behavior(),
  );
  answer(&kit, &journal, Answer::Accept);
  for n in [3, 2, 0] {
    actor.tell(n);
  }
  answer(&kit, &journal, Answer::Fail);
  time.time_passes(delay * 2);
  answer(&kit, &journal, Answer::Accept);
  assert!(log.lock().unwrap().is_empty());
  actor.tell(0);
  answer(&kit, &journal, Answer::Accept);
  assert_eq!(*log.lock().unwrap(), ["3:1", "2:1"]);
}

#[test]
fn bounded_stash_drops_or_fails() {
  for fail in [false, true] {
    let (kit, journal) = system();
    let lost = lost_messages::<u8>(&kit);
    let actor = kit.spawn(
      EventSourcedBehavior::new("bounded", String::new(), |_, _: &u8| Effect::stash(), APPEND)
        .with_stash_capacity(NonZeroU64::MIN)
        .with_stash_overflow_failure(fail)
        .into_behavior(),
    );
    answer(&kit, &journal, Answer::Accept);
    actor.tell(1);
    actor.tell(2);
    run_until_idle(&kit);
    assert_eq!(kit.system().classic().is_actor_terminated(&actor.to_classic().unwrap()), fail);
    assert_eq!(lost.lock().unwrap().contains(&"dropped"), !fail);
  }
}

#[test]
fn snapshot_and_tag_state_follow_the_single_and_batch_paths() {
  for single in [true, false] {
    let (kit, journal) = system();
    let seen = Arc::new(Mutex::new(vec![]));
    let observations = seen.clone();
    let actor = kit.spawn(
      EventSourcedBehavior::new(
        "tagged",
        String::new(),
        move |_, _: &()| {
          if single {
            Effect::persist("2".to_owned())
          } else {
            Effect::persist_all(vec!["2".to_owned()])
          }
        },
        APPEND,
      )
      .snapshot_when(move |s, _, seq| {
        observations.lock().unwrap().push((s.clone(), seq));
        false
      })
      .with_tagger_for_state(|s, e| vec![format!("{s}-{e}")])
      .into_behavior(),
    );
    answer(&kit, &journal, Answer::Accept);
    actor.tell(());
    answer(&kit, &journal, Answer::Accept);
    assert_eq!(*seen.lock().unwrap(), [(if single { "2" } else { "" }.to_owned(), 1)]);
    assert_eq!(journal.rows()[0].tags, ["2-2"]);
  }
}

#[test]
fn stopping_one_actor_releases_only_its_own_stash() {
  let (kit, journal) = system();
  let template = EventSourcedBehavior::new(
    "isolation",
    String::new(),
    |_, m: &Option<Arc<()>>| -> Effect<String, String> {
      if m.is_some() {
        Effect::stash().into()
      } else {
        Effect::stop().into()
      }
    },
    APPEND,
  )
  .into_behavior();
  let first = kit.spawn(template.clone());
  answer(&kit, &journal, Answer::Accept);
  let second = kit.spawn(template);
  answer(&kit, &journal, Answer::Accept);
  let payload = Arc::new(());
  first.tell(Some(payload.clone()));
  second.tell(Some(payload.clone()));
  run_until_idle(&kit);
  assert_eq!(Arc::strong_count(&payload), 3);
  first.tell(None);
  run_until_idle(&kit);
  assert_eq!(Arc::strong_count(&payload), 2);
  second.tell(None);
  run_until_idle(&kit);
  assert_eq!(Arc::strong_count(&payload), 1);
}

/// Shorter than every backoff below, and longer than a tick of the scheduler.
const MARGIN: Duration = Duration::from_millis(100);

/// Stores "1" at 0, stores it and stops at 1, and answers with its state at any other command.
fn failing_writer(to: ActorRef<String>, strategy: BackoffSupervisorStrategy) -> Behavior<u8> {
  EventSourcedBehavior::new(
    "failing-writer",
    String::new(),
    move |_, command: &u8| -> Effect<String, String> {
      match command {
        | 0 => Effect::persist("1".to_owned()).into(),
        | 1 => Effect::persist("1".to_owned()).then_stop().into(),
        | _ => Effect::none().then_reply(to.clone(), |state: &String| format!("state {state}")).into(),
      }
    },
    APPEND,
  )
  .on_persist_failure(strategy)
  .into_behavior()
}

fn is_terminated(kit: &TestKit, actor: &ActorRef<u8>) -> bool {
  kit.system().classic().is_actor_terminated(&actor.to_classic().unwrap())
}

/// Lets `amount` of virtual time pass, and handles what became due.
fn pass(kit: &TestKit, amount: Duration) {
  ManualTime::from_system(kit.system()).time_passes(amount);
  run_until_idle(kit);
}

/// The supervisor of `onPersistFailure` (`EventSourcedBehaviorImpl.scala:253`) doubles its delay up to the
/// maximum (`Supervision.scala:189-200`), and gives up at the limit (`Supervision.scala:339-345`).
#[test]
fn failed_writes_double_the_backoff_up_to_its_maximum_and_stop_the_actor_at_the_limit() {
  let (kit, journal) = system();
  let (to, _) = probe(&kit);
  let second = Duration::from_secs(1);
  let strategy = SupervisorStrategy::restart_with_backoff(second, second * 3, 0.0)
    .with_max_restarts(3)
    .with_reset_backoff_after(second * 60);
  let actor = kit.spawn(failing_writer(to, strategy));
  answer(&kit, &journal, Answer::Accept);
  for delay in [second, second * 2, second * 3] {
    actor.tell(0);
    answer(&kit, &journal, Answer::Fail);
    pass(&kit, delay - MARGIN);
    assert!(!journal.is_waiting(), "no recovery before {delay:?}");
    pass(&kit, MARGIN * 2);
    assert!(journal.is_waiting(), "a recovery after {delay:?}");
    answer(&kit, &journal, Answer::Accept);
    assert!(!is_terminated(&kit, &actor), "{delay:?}");
  }
  actor.tell(0);
  answer(&kit, &journal, Answer::Fail);
  assert!(is_terminated(&kit, &actor));
  pass(&kit, second * 10);
  assert!(!journal.is_waiting(), "a stopped actor does not recover");
}

/// A failed recovery backs off like a failed write (`ReplayingEvents.scala:291`, `EventSourcedBehaviorImpl.scala:253`).
/// The supervisor stashes the commands that come during the backoff (`Supervision.scala:286-289`) and hands them to the
/// next incarnation (`Supervision.scala:407-416`), behind those that the behavior had stashed before.
#[test]
fn commands_wait_through_the_backoff_of_either_failure_and_are_handled_in_order() {
  for write_fails in [false, true] {
    let (kit, journal) = system();
    let (to, log) = probe(&kit);
    let delay = Duration::from_secs(1);
    let behavior = EventSourcedBehavior::new(
      "waiting-commands",
      String::new(),
      move |_, command: &u8| Effect::persist(command.to_string()).then_reply(to.clone(), String::clone),
      APPEND,
    );
    let strategy = SupervisorStrategy::restart_with_backoff(delay, delay, 0.0);
    let actor = kit.spawn(behavior.on_persist_failure(strategy).into_behavior());
    if write_fails {
      answer(&kit, &journal, Answer::Accept);
      actor.tell(0);
    }
    actor.tell(1);
    answer(&kit, &journal, Answer::Fail);
    actor.tell(2);
    actor.tell(3);
    pass(&kit, delay - MARGIN);
    assert!(!journal.is_waiting(), "no recovery before the backoff ends, write fails: {write_fails}");
    pass(&kit, MARGIN * 2);
    for _ in 0..4 {
      answer(&kit, &journal, Answer::Accept);
    }
    assert_eq!(*log.lock().unwrap(), ["1", "12", "123"], "write fails: {write_fails}");
    assert!(!is_terminated(&kit, &actor), "write fails: {write_fails}");
  }
}

/// A failed write runs no side effect (`Running.scala:859-867,873-875`), and takes the `PoisonPill` that
/// waited for it along: the pill is part of the state that failed (`Running.scala:883-886`), and the
/// next incarnation starts without one (`RequestingRecoveryPermit.scala:78`).
#[test]
fn a_stop_that_waits_for_a_write_does_not_outlive_the_failure_of_the_write() {
  for poison in [false, true] {
    let (kit, journal) = system();
    let (to, log) = probe(&kit);
    let delay = Duration::from_secs(1);
    let actor = kit.spawn(failing_writer(to, SupervisorStrategy::restart_with_backoff(delay, delay, 0.0)));
    answer(&kit, &journal, Answer::Accept);
    actor.tell(u8::from(!poison));
    run_until_idle(&kit);
    if poison {
      actor.unsafe_upcast::<PoisonPill>().tell(PoisonPill);
    }
    answer(&kit, &journal, Answer::Fail);
    pass(&kit, delay * 2);
    assert!(journal.is_waiting(), "the actor recovers, poison: {poison}");
    answer(&kit, &journal, Answer::Accept);
    actor.tell(2);
    run_until_idle(&kit);
    assert_eq!(*log.lock().unwrap(), ["state "], "poison: {poison}");
    assert!(!is_terminated(&kit, &actor), "poison: {poison}");
  }
}

/// A stop by the parent leaves the end of the backoff to the dead letters (`Supervision.scala:202-204`).
/// A `PoisonPill` is a signal, so it waits for the restart (`Supervision.scala:269-274`) and stops the
/// actor after the recovery (`RequestingRecoveryPermit.scala:71-72`, `ReplayingEvents.scala:307-308`).
#[test]
fn a_stop_during_the_backoff_of_a_failed_write_ends_the_actor() {
  for poison in [false, true] {
    let (kit, journal) = system();
    let (to, _) = probe(&kit);
    let delay = Duration::from_secs(1);
    let actor = kit.spawn(failing_writer(to, SupervisorStrategy::restart_with_backoff(delay, delay, 0.0)));
    answer(&kit, &journal, Answer::Accept);
    actor.tell(0);
    answer(&kit, &journal, Answer::Fail);
    if poison {
      actor.unsafe_upcast::<PoisonPill>().tell(PoisonPill);
    } else {
      kit.stop(&actor);
    }
    run_until_idle(&kit);
    assert_eq!(is_terminated(&kit, &actor), !poison);
    pass(&kit, delay * 2);
    assert_eq!(journal.is_waiting(), poison, "only the actor with the pill recovers");
    if poison {
      answer(&kit, &journal, Answer::Accept);
    }
    assert!(is_terminated(&kit, &actor), "poison: {poison}");
  }
}
