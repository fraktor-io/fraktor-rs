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

use alloc::{format, string::String, vec::Vec};

use serde::Deserialize;
use spin::Mutex;

use super::{
  death_watch_delivery_order::{queue_watch_for_direct_receive, ObservedBoundary, RecordsMessages},
  ActorRef, ActorSystem, DispatchSettings, Executor, Mailbox, Message, Props, RunOutcome, Terminated, UnwindCatcher,
};
use crate::kernel::{
  actor::{dead_letter::SuppressedDeadLetter, dispatch_settings::MailboxDefinition},
  event::EventClass,
  sync::Arc,
};
use portable_atomic::{AtomicUsize, Ordering};

use crate::kernel::actor::dispatch_settings::PushTimeout;
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Checkpoint {
  input: String,
  queued_notices: usize,
  refused: usize,
  received: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Traces {
  retains_old_value_test: Vec<Checkpoint>,
  unwatch_clears_old_value_test: Vec<Checkpoint>,
  calling_thread_delivers_test: Vec<Checkpoint>,
}

struct Replay {
  system: ActorSystem,
  boundary: Arc<ObservedBoundary>,
  watcher: ActorRef,
  watchee: ActorRef,
  received: Arc<Mutex<Vec<&'static str>>>,
  refused: Arc<AtomicUsize>,
}

impl Replay {
  fn new() -> Self {
    let boundary = Arc::new(ObservedBoundary::new());
    let mut system = ActorSystem::with_failure_catcher("BoundedDeathWatch", boundary.clone(), Arc::new(UnwindCatcher));
    let mut settings = DispatchSettings::new();
    settings.define_dispatcher("bounded-one", MailboxDefinition::bounded(1, 0).with_push_timeout(PushTimeout::ZERO));
    Executor::lend(system.executor_for_test(), |executor| executor.set_dispatch_settings(settings));

    let received = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&received);
    let watcher = system.actor_of(Props::new(move || RecordsMessages(Arc::clone(&log))).with_dispatcher("bounded-one"));
    let watchee = system.actor_of(Props::empty());
    let refused = Arc::new(AtomicUsize::new(0));
    let refused_log = Arc::clone(&refused);
    let dead_letters = system.dead_letters();
    let target = watchee.clone();
    let listener = system.function_ref("refused-notices", move |_: Option<&ActorRef>, message: Message| {
      if message.downcast_ref::<SuppressedDeadLetter>().is_some_and(|letter| {
        letter.recipient() == &dead_letters
          && letter.message().downcast_ref::<Terminated>().is_some_and(|notice| notice.target() == &target)
      }) {
        refused_log.fetch_add(1, Ordering::Relaxed);
      }
    });
    system.event_stream().subscribe(Some(listener), EventClass::of::<SuppressedDeadLetter>());
    system.run_until_idle();

    Self { system, boundary, watcher, watchee, received, refused }
  }

  fn advance(&self, executor: &Executor, input: &str) {
    let mailbox = executor.mailbox_of(&self.watcher).unwrap();
    match input {
      | "ready" => {},
      | "watch_old" => executor.watch_with(&self.watcher, &self.watchee, "old"),
      | "refuse" => {
        assert!(mailbox.suspend());
        executor.stop(&self.watchee);
        self.watcher.tell("filler", self.watcher.clone());
      },
      | "drain_filler" | "consume_notice" => {
        assert!(mailbox.resume());
        Mailbox::schedule(&mailbox);
      },
      | "unwatch" => executor.unwatch(&self.watcher, &self.watchee),
      | "queue_notice" => {
        assert!(mailbox.suspend());
        executor.watch_with(&self.watcher, &self.watchee, "new");
      },
      | "calling_thread" => return self.receive_directly(executor),
      | other => panic!("unknown bounded DeathWatch input {other}"),
    }
    executor.run_until_idle();
  }

  fn receive_directly(&self, executor: &Executor) {
    queue_watch_for_direct_receive(executor, &self.watcher, &self.watchee, "new");
    let system = self.system.downgrade();
    self.boundary.reenter_on_next_schedule(system.clone());
    let outcome = system.receive_directly(&self.watcher, Message::new("direct"), self.system.dead_letters());
    assert!(matches!(outcome, RunOutcome::Completed));
  }

  /// Applies `step` and returns how the real system differs from it.
  fn check(&self, trace: &str, step: &Checkpoint) -> Result<(), String> {
    Executor::lend(self.system.executor_for_test(), |executor| {
      self.advance(executor, &step.input);
      let input = &step.input;
      let refused = self.refused.load(Ordering::Relaxed);
      if refused != step.refused {
        return Err(format!("{trace} {input}: refused notices {refused}, the model has {}", step.refused));
      }
      let queued = executor.queued_notices.load(Ordering::Relaxed);
      if queued != step.queued_notices {
        return Err(format!("{trace} {input}: queued notices {queued}, the model has {}", step.queued_notices));
      }
      let received = self.received.lock().clone();
      if received != step.received.iter().map(String::as_str).collect::<Vec<_>>() {
        return Err(format!("{trace} {input}: received messages {received:?}, the model has {:?}", step.received));
      }
      Ok(())
    })
  }
}

fn runs(fixture: &str) -> [(&'static str, Vec<Checkpoint>); 3] {
  let traces: Traces = itf::from_str(fixture).expect("decode the bounded DeathWatch traces");
  [
    ("retainsOldValueTest", traces.retains_old_value_test),
    ("unwatchClearsOldValueTest", traces.unwatch_clears_old_value_test),
    ("callingThreadDeliversTest", traces.calling_thread_delivers_test),
  ]
}

/// Replays `steps` on a new system and returns the first step where the
/// real system differs, or `None` when it follows every step.
fn first_difference(trace: &str, steps: &[Checkpoint]) -> Option<String> {
  assert!(steps.len() > 1);
  let replay = Replay::new();
  steps.iter().find_map(|step| replay.check(trace, step).err())
}

#[test]
#[ignore = "model replay runs in the quint CI job"]
fn replays_admission_after_bounded_death_watch_refusal() {
  for (name, steps) in runs(include_str!("../../../../fraktor-actor/tests/bounded_death_watch_traces.json")) {
    if let Some(difference) = first_difference(name, &steps) {
      panic!("{difference}");
    }
  }
}

// Negative controls (#855): each mutant breaks one rule of the spec, written by
// scripts/bounded_death_watch_traces.py, and the real system rejects the run
// it changes at the check of that rule.
#[test]
#[ignore = "model replay runs in the quint CI job"]
fn rejects_each_bounded_death_watch_mutant() {
  for (variant, fixture, run, rejected_at) in [
    (
      "refusal_unreported",
      include_str!("../../../../fraktor-actor/tests/bounded_death_watch_refusal_unreported_traces.json"),
      "retainsOldValueTest",
      "retainsOldValueTest refuse: refused notices",
    ),
    (
      "new_value_replaces_old",
      include_str!("../../../../fraktor-actor/tests/bounded_death_watch_new_value_replaces_old_traces.json"),
      "retainsOldValueTest",
      "retainsOldValueTest consume_notice: received messages",
    ),
    (
      "unwatch_keeps_old",
      include_str!("../../../../fraktor-actor/tests/bounded_death_watch_unwatch_keeps_old_traces.json"),
      "unwatchClearsOldValueTest",
      "unwatchClearsOldValueTest consume_notice: received messages",
    ),
    (
      "notice_before_direct",
      include_str!("../../../../fraktor-actor/tests/bounded_death_watch_notice_before_direct_traces.json"),
      "callingThreadDeliversTest",
      "callingThreadDeliversTest calling_thread: received messages",
    ),
  ] {
    let (name, steps) =
      runs(fixture).into_iter().find(|(name, _)| *name == run).expect("the mutant's fixture has the run");
    let difference = first_difference(name, &steps).unwrap_or_else(|| panic!("the real system replays {variant}"));
    assert!(difference.starts_with(rejected_at), "{variant}: {difference}");
  }
}
