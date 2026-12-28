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

//! Signal order and error precedence at the recovery and write boundaries.

use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{BackoffSupervisorStrategy, Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_persistence_kernel::{journal::JournalSettings, snapshot::SnapshotStoreSettings};
use fraktor_persistence_typed_kernel::{
  signal::{EffectorSignal, EventSourcedSignal},
  EventRejectedError, EventSourcedEffector, JournalFailureError,
};
use fraktor_testkit_typed::{logging_test_kit::LoggingTestKit, ManualTime};

use crate::{
  aggregate_fixture::{
    aggregate, config, run_until_idle, Answer, Fixture, Kind, Log, Resumable, TestKit, Tools, Watched,
  },
  four_phase_pekko_spec::{
    base_config, build_kit, seed_events, simple_behavior, Cmd, MemJournal, MemSnapshotStore, OpReply,
  },
};

pub(super) type Failures<T = FailureCause> = Arc<Mutex<Vec<T>>>;

fn watched_child<M: Send + 'static>(kit: &TestKit, behavior: Behavior<M>) -> (ActorRef<M>, Failures) {
  observe_failures(kit, behavior, FailureCause::clone)
}

pub(super) fn observe_failures<M: Send + 'static, T: Send + 'static>(
  kit: &TestKit,
  behavior: Behavior<M>,
  observe: impl Fn(&FailureCause) -> T + Clone + Send + Sync + 'static,
) -> (ActorRef<M>, Failures<T>) {
  let child = Arc::new(Mutex::new(None));
  let failures = Failures::default();
  let (started, observed) = (child.clone(), failures.clone());
  let _parent = kit.spawn::<()>(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    let actor = ctx.spawn_anonymous(behavior.clone());
    ctx.watch(&actor);
    *started.lock().expect("child") = Some(actor);
    let observed = observed.clone();
    let observe = observe.clone();
    Behaviors::receive_signal(move |_, signal: &Signal| {
      if let Signal::ChildFailed(failed) = signal {
        observed.lock().expect("failures").push(observe(failed.cause()));
      }
      Behaviors::same()
    })
  }));
  run_until_idle(kit);
  let actor = child.lock().expect("child").take().expect("started child");
  (actor, failures)
}

fn only_failure(failures: &Failures) -> FailureCause {
  let failures = failures.lock().expect("failures");
  assert_eq!(failures.len(), 1);
  failures[0].clone()
}

pub(super) fn backoff() -> BackoffSupervisorStrategy {
  SupervisorStrategy::restart_with_backoff(Duration::from_secs(1), Duration::from_secs(1), 0.0)
}

#[test]
fn should_deliver_write_failure_and_rejection_signal_once_for_multi_event_batch_under_resume() {
  for (reply, expected) in [(Answer::Fail, "failed"), (Answer::Reject, "rejected")] {
    let fixture = Fixture::new("ResumeBatch");
    let signals = Arc::new(Mutex::new(Vec::new()));
    let seen = signals.clone();
    let cfg = config().with_signal_handler(move |state, signal| {
      let name = match signal {
        | EffectorSignal::Persistence(EventSourcedSignal::JournalPersistFailed(cause)) => {
          assert!(cause.to_string().contains("disk"));
          "failed"
        },
        | EffectorSignal::Persistence(EventSourcedSignal::JournalPersistRejected(cause)) => {
          assert!(cause.to_string().contains("refused"));
          "rejected"
        },
        | _ => return Ok(false),
      };
      seen.lock().expect("signals").push((name, state.0.clone()));
      Ok(true)
    });
    let behavior = EventSourcedEffector::behavior(cfg, |_, _, effector| {
      Ok(aggregate(Tools::new(effector, Log::default(), Watched::default())))
    });
    let actor = fixture.kit.spawn(Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::resume()));
    run_until_idle(&fixture.kit);
    fixture.answer(Answer::Accept);
    fixture.send(&actor, Kind::Batch, 1);
    fixture.answer(reply);
    assert!(!fixture.has_stopped(&actor));
    assert_eq!(*signals.lock().expect("signals"), [(expected, vec![1, 2])]);
  }
}

#[test]
fn should_preserve_stash_when_write_failure_handler_returns_journal_failure_error_under_backoff() {
  for reply in [OpReply::Fail, OpReply::Reject] {
    let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
    journal.write_gate.set_hold(true);
    let kit =
      build_kit("RestartWrite", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 1, true);
    let time = ManualTime::from_system(kit.system());
    let log = Arc::new(Mutex::new(Vec::new()));
    let cfg = base_config("restart").with_on_persist_failure(backoff()).with_signal_handler(|_, signal| {
      if let EffectorSignal::Persistence(
        EventSourcedSignal::JournalPersistFailed(cause) | EventSourcedSignal::JournalPersistRejected(cause),
      ) = signal
      {
        return Err(JournalFailureError::persist("restart", 1, cause.clone()).into());
      }
      Ok(false)
    });
    let actor = kit.spawn(simple_behavior(cfg, log.clone()));
    actor.tell(Cmd::Add(1));
    actor.tell(Cmd::Add(2));
    run_until_idle(&kit);
    journal.write_gate.release(reply);
    run_until_idle(&kit);
    assert_eq!(*log.lock().expect("log"), ["recovered:[]"]);
    journal.write_gate.set_hold(false);
    time.time_passes(Duration::from_secs(2));
    run_until_idle(&kit);
    assert_eq!(*log.lock().expect("log"), ["recovered:[]", "recovered:[]", "persisted:2"]);
  }
}

#[test]
fn should_replace_rejected_and_failed_write_error_with_signal_handler_error() {
  for reply in [OpReply::Fail, OpReply::Reject] {
    for panics in [false, true] {
      let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
      journal.write_gate.set_hold(true);
      let kit =
        build_kit("ReplaceWrite", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 1, true);
      let cfg = base_config("replace").with_on_persist_failure(backoff()).with_signal_handler(move |_, signal| {
        if let EffectorSignal::Persistence(
          EventSourcedSignal::JournalPersistFailed(_) | EventSourcedSignal::JournalPersistRejected(_),
        ) = signal
        {
          assert!(!panics, "signal panic");
          return Err(ActorError::custom(Resumable));
        }
        Ok(false)
      });
      let (actor, failures) = watched_child(&kit, simple_behavior(cfg, Default::default()));
      actor.tell(Cmd::Add(1));
      run_until_idle(&kit);
      journal.write_gate.release(reply);
      run_until_idle(&kit);
      let failure = only_failure(&failures);
      if panics {
        assert_eq!(failure.message(), Some("signal panic"));
      } else {
        assert!(failure.is::<Resumable>());
      }
    }
  }
}

#[test]
fn should_log_recovery_failed_handler_error_and_preserve_original_recovery_cause() {
  for snapshot in [true, false] {
    let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
    let kit =
      build_kit("RecoveryError", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 1, false);
    seed_events(&kit, "recover", &[1]);
    let (gate, reason) =
      if snapshot { (&snaps.load_gate, "snapshot load failed") } else { (&journal.replay_gate, "replay failed") };
    gate.set_hold(true);
    let reported = Arc::new(Mutex::new(Vec::new()));
    let seen = reported.clone();
    let cfg = base_config("recover").with_signal_handler(move |_, signal| {
      if let EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(cause)) = signal {
        seen.lock().expect("signals").push(cause.to_string());
        return Err(ActorError::custom(Resumable));
      }
      Ok(false)
    });
    let (_, failures) = watched_child(&kit, simple_behavior(cfg, Default::default()));
    LoggingTestKit::error("Error while processing signal").expect(kit.system(), || {
      gate.release(OpReply::Fail);
      run_until_idle(&kit);
    });
    let failure = only_failure(&failures);
    assert!(failure.is::<JournalFailureError>());
    let cause = failure.cause().and_then(FailureCause::message).expect("original cause");
    assert!(cause.contains(reason), "{cause}");
    assert_eq!(*reported.lock().expect("signals"), [cause]);
  }
}

#[test]
fn should_fail_identically_without_signal_handler_configured() {
  for (recovery, reply) in [(true, Answer::Fail), (false, Answer::Fail), (false, Answer::Reject)] {
    let fixture = Fixture::new("NoHandler");
    let behavior = EventSourcedEffector::behavior(config(), |_, _, effector| {
      Ok(aggregate(Tools::new(effector, Log::default(), Watched::default())))
    });
    let (actor, failures) = watched_child(&fixture.kit, behavior);
    if !recovery {
      fixture.answer(Answer::Accept);
      fixture.send(&actor, Kind::Persist, 1);
    }
    fixture.answer(reply);
    let failure = only_failure(&failures);
    assert_eq!(failure.is::<EventRejectedError>(), matches!(reply, Answer::Reject));
    assert_eq!(failure.is::<JournalFailureError>(), matches!(reply, Answer::Fail));
    assert!(failure.cause().is_some());
  }
}

#[test]
fn should_deliver_recovery_signal_before_recovery_fails() {
  check_recovery_signals(false);
}

#[test]
fn should_log_actor_signal_errors_and_continue_recovery_until_the_journal_fails() {
  check_recovery_signals(true);
}

fn check_recovery_signals(throws: bool) {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit =
    build_kit("RecoverySignals", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 1, false);
  seed_events(&kit, "queued", &[9]);
  snaps.load_gate.set_hold(true);
  journal.replay_gate.set_hold(true);
  let blocker = kit.spawn(simple_behavior(base_config("blocker"), Default::default()));
  run_until_idle(&kit);
  let watched: Vec<_> = (0..3).map(|_| kit.spawn(Behaviors::receive_message(|()| Behaviors::stopped()))).collect();
  let log = Arc::new(Mutex::new(Vec::new()));
  let seen = log.clone();
  let cfg = base_config("queued").with_signal_handler(move |state, signal| {
    match signal {
      | EffectorSignal::Actor(Signal::Terminated(_)) => {
        seen.lock().expect("signals").push(format!("terminated:{:?}", state.0));
        if throws {
          return Err(ActorError::custom(Resumable));
        }
      },
      | EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(_)) => {
        seen.lock().expect("signals").push("failed".into())
      },
      | _ => return Ok(false),
    }
    Ok(true)
  });
  let targets = watched.clone();
  let behavior = simple_behavior(cfg, Default::default());
  let (_, failures) = watched_child(
    &kit,
    Behaviors::setup(move |ctx: &mut dyn ActorContext<Cmd>| {
      for target in &targets {
        ctx.watch(target);
      }
      behavior.clone()
    }),
  );
  for (index, target) in watched.iter().enumerate() {
    match index {
      | 0 => assert_eq!(snaps.load_gate.pending(), 1),
      | 1 => {
        kit.stop(&blocker);
        run_until_idle(&kit);
        assert_eq!(snaps.load_gate.pending(), 2);
      },
      | _ => {
        snaps.load_gate.release(OpReply::Ok);
        snaps.load_gate.release(OpReply::Ok);
        run_until_idle(&kit);
        assert_eq!(journal.replay_gate.pending(), 1);
      },
    }
    let stop = || {
      target.tell(());
      run_until_idle(&kit);
    };
    if throws {
      LoggingTestKit::error("Error while processing signal").expect(kit.system(), stop);
    } else {
      stop();
    }
    assert_eq!(*log.lock().expect("log"), vec!["terminated:[]"; index + 1]);
  }
  journal.replay_gate.release(OpReply::Fail);
  run_until_idle(&kit);
  assert_eq!(*log.lock().expect("log"), ["terminated:[]", "terminated:[]", "terminated:[]", "failed"]);
  assert!(only_failure(&failures).is::<JournalFailureError>());
}
