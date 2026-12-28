// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `stash_unstash_failure_contract.qnt` on real typed actors.

// Replays the runs of crates/actor-typed/kernel/specs/interface/stash_unstash_failure_contract.qnt
// on a typed actor in a running system (#1713, #1295). The rows drive the
// actor: each behavior reads the next row to learn whether to unstash, return
// a behavior or fail, and an unstash takes as many messages as the run hands
// to that unstash, or the whole stash when the run fails inside it, as
// `unstashAll` does in `StashSpec`. The actor runs under no supervision for a
// run that stops, under `Behaviors::supervise` with resume for a run that
// resumes. A run that restarts uses `Behaviors::supervise` with restart both
// for a user actor and for a system actor. Each actor starts with the
// stash its initial behavior builds with `Behaviors::with_stash`. The replay then compares, row by row, the
// behaviors that handled the messages, the behavior that got PostStop or
// PreRestart, the behavior a resume went on with and the size of the stash.
// The fixtures come from scripts/quint_fixtures/stash_unstash_failure.py.

use std::{
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
  stash::StashBuffer,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestKitSettings};
use serde::Deserialize;

const STOPS: [&str; 2] = ["crash", "failError"];
const RESTARTS: [&str; 2] = ["crashRestart", "failErrorRestart"];
const RESUMES: [&str; 2] = ["crashResume", "failErrorResume"];

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Observed {
  handlers: Vec<u32>,
  #[serde(rename = "postStop")]
  post_stop: u32,
  #[serde(rename = "preRestart")]
  pre_restart: u32,
  stashed: u32,
  #[serde(rename = "resumedTo")]
  resumed_to: u32,
}

#[derive(Clone, Deserialize)]
struct Row {
  action: String,
  frames: Vec<u32>,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  actor: Observed,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Supervision {
  Stop,
  Restart,
  Resume,
}

// How the actor under test is spawned and supervised.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Spawn {
  Unsupervised,
  SupervisedRestart,
  SystemRestart,
  SupervisedResume,
}

#[derive(Clone)]
struct Script {
  rows: Arc<Vec<Row>>,
  cursor: Arc<AtomicUsize>,
  handlers: Arc<Mutex<Vec<u32>>>,
  // The size of the stash after each message the run hands out.
  sizes: Arc<Mutex<Vec<u32>>>,
  stash: Arc<Mutex<Option<StashBuffer<u32>>>>,
  filled: Arc<AtomicBool>,
  resumed: Arc<AtomicBool>,
  // The behavior and the size of the stash the first message after a resume
  // finds.
  resumed_to: Arc<Mutex<Option<(u32, u32)>>>,
  signal: ActorRef<(bool, u32)>,
  done: ActorRef<usize>,
}

impl Script {
  fn peek(&self) -> Option<&Row> {
    self.rows.get(self.cursor.load(Ordering::SeqCst))
  }

  fn advance(&self) -> &Row {
    &self.rows[self.cursor.fetch_add(1, Ordering::SeqCst)]
  }

  fn stash(&self) -> StashBuffer<u32> {
    self.stash.lock().expect("stash").clone().expect("the initial behavior built the stash")
  }

  // The messages the run hands to the unstash of the row at `at`: the
  // `handle` rows at its depth until it finishes, or the whole stash when the
  // run fails before it finishes.
  fn messages_of(&self, at: usize) -> usize {
    let depth = self.rows[at].frames.len();
    let rest = &self.rows[at + 1..];
    let finished = rest.iter().find(|row| row.frames.len() < depth).is_some_and(|row| row.action == "finishUnstash");
    if !finished {
      return self.stash().size();
    }
    rest
      .iter()
      .take_while(|row| row.frames.len() >= depth)
      .filter(|row| row.action == "handle" && row.frames.len() == depth)
      .count()
  }

  // The initial behavior: it builds the stash, filled with the run's messages
  // when the actor first starts and empty when it restarts.
  fn initial(&self, messages: u32) -> Behavior<u32> {
    let script = self.clone();
    Behaviors::with_stash(16, move |buffer| {
      if !script.filled.swap(true, Ordering::SeqCst) {
        for message in 0..messages {
          buffer.stash(message);
        }
      }
      *script.stash.lock().expect("stash") = Some(buffer);
      script.behavior(1)
    })
  }

  fn behavior(&self, id: u32) -> Behavior<u32> {
    let script = self.clone();
    let signal_probe = self.signal.clone();
    Behaviors::try_receive_with_signal(
      move |context, _: u32| script.handle(id, context),
      move |_, signal| {
        match signal {
          | Signal::PostStop => signal_probe.tell((false, id)),
          | Signal::PreRestart => signal_probe.tell((true, id)),
          | _ => {},
        }
        Ok(Behaviors::same())
      },
    )
  }

  fn handle(&self, id: u32, context: &mut dyn ActorContext<u32>) -> Result<Behavior<u32>, ActorError> {
    if self.peek().is_some_and(|row| row.action == "handle") {
      self.advance();
      self.handlers.lock().expect("handlers").push(id);
      self.sizes.lock().expect("sizes").push(u32::try_from(self.stash().size()).expect("a few messages"));
    } else if self.resumed.load(Ordering::SeqCst) {
      let size = u32::try_from(self.stash().size()).expect("a few messages");
      self.resumed_to.lock().expect("resumed_to").get_or_insert((id, size));
    }
    loop {
      let Some(row) = self.peek() else {
        self.done.tell(self.stash().size());
        return Ok(Behaviors::same());
      };
      match row.action.as_str() {
        | "unstash" => {
          let at = self.cursor.load(Ordering::SeqCst);
          let row = self.advance();
          let unstashing = self.behavior(*row.frames.last().expect("the new unstash"));
          let outermost = row.frames.len() == 1;
          let result = self.stash().try_unstash(context, unstashing, self.messages_of(at), |message| message)?;
          assert_eq!(self.advance().action, "finishUnstash", "the unstash returns where the run finishes it");
          if outermost {
            return Ok(result);
          }
        },
        | "handled(true)" => {
          let row = self.advance();
          return Ok(self.behavior(*row.frames.last().expect("the unstash in progress")));
        },
        | "handled(false)" => {
          self.advance();
          return Ok(Behaviors::same());
        },
        | action @ ("crash" | "crashRestart" | "crashResume") => {
          self.resumed.store(action == "crashResume", Ordering::SeqCst);
          self.advance();
          panic!("the run fails here");
        },
        | action @ ("failError" | "failErrorRestart" | "failErrorResume") => {
          self.resumed.store(action == "failErrorResume", Ordering::SeqCst);
          self.advance();
          return Err(ActorError::custom("the run fails with ActorError"));
        },
        | other => panic!("unmapped Quint action {other}"),
      }
    }
  }
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("the Quint fixture decodes");
  runs
    .into_iter()
    .map(|(run, rows)| (run, serde_json::from_value(rows).expect("each row carries the observed fields")))
    .collect()
}

fn supervision_of(rows: &[Row]) -> Supervision {
  let failures: Vec<&str> = rows
    .iter()
    .map(|row| row.action.as_str())
    .filter(|action| STOPS.contains(action) || RESTARTS.contains(action) || RESUMES.contains(action))
    .collect();
  match failures.as_slice() {
    | [failure] if STOPS.contains(failure) => Supervision::Stop,
    | [failure] if RESTARTS.contains(failure) => Supervision::Restart,
    | [failure] if RESUMES.contains(failure) => Supervision::Resume,
    | other => panic!("the run must fail once, got {other:?}"),
  }
}

fn replay(rows: Vec<Row>) -> Result<(), Box<Diverged>> {
  assert_eq!(rows.first().map(|row| row.action.as_str()), Some("init"), "the run starts with init");
  let spawns: &[Spawn] = match supervision_of(&rows) {
    | Supervision::Stop => &[Spawn::Unsupervised],
    | Supervision::Restart => &[Spawn::SupervisedRestart, Spawn::SystemRestart],
    | Supervision::Resume => &[Spawn::SupervisedResume],
  };
  let rows = Arc::new(rows);
  spawns.iter().try_for_each(|spawn| replay_spawned(Arc::clone(&rows), *spawn))
}

fn replay_spawned(rows: Arc<Vec<Row>>, spawn: Spawn) -> Result<(), Box<Diverged>> {
  let messages = rows[0].state.stashed;
  let kit = ActorTestKit::new("StashUnstashFailureMbt");
  let probe = kit.create_test_probe::<(bool, u32)>();
  let done = kit.create_test_probe::<usize>();
  let script = Script {
    rows,
    cursor: Arc::new(AtomicUsize::new(1)),
    handlers: Arc::new(Mutex::new(Vec::new())),
    sizes: Arc::new(Mutex::new(Vec::new())),
    stash: Arc::new(Mutex::new(None)),
    filled: Arc::new(AtomicBool::new(false)),
    resumed: Arc::new(AtomicBool::new(false)),
    resumed_to: Arc::new(Mutex::new(None)),
    signal: probe.actor_ref().clone(),
    done: done.actor_ref().clone(),
  };
  let initial = script.initial(messages);
  let actor = match spawn {
    | Spawn::Unsupervised => kit.spawn(initial),
    | Spawn::SupervisedRestart => {
      kit.spawn(Behaviors::supervise(initial).on_failure_any(SupervisorStrategy::restart()))
    },
    | Spawn::SystemRestart => kit
      .system()
      .system_actor_of(Behaviors::supervise(initial).on_failure_any(SupervisorStrategy::restart()), "restarting")
      .expect("the system takes the restarting actor"),
    | Spawn::SupervisedResume => kit.spawn(Behaviors::supervise(initial).on_failure_any(SupervisorStrategy::resume())),
  };
  for _ in 0..3 {
    actor.tell(u32::MAX);
  }
  let (post_stop, pre_restart) = match spawn {
    | Spawn::SupervisedResume => {
      done.receive_message();
      probe.expect_no_message_within(TestKitSettings::new().dilated(Duration::from_millis(100)));
      (0, 0)
    },
    | Spawn::Unsupervised | Spawn::SupervisedRestart | Spawn::SystemRestart => {
      let (is_pre_restart, signaled_id) = probe.receive_message();
      if is_pre_restart {
        (0, signaled_id)
      } else {
        (signaled_id, 0)
      }
    },
  };
  let restarted_size = matches!(spawn, Spawn::SupervisedRestart | Spawn::SystemRestart)
    .then(|| u32::try_from(done.receive_message()).expect("a few messages"));
  let handlers = script.handlers.lock().expect("handlers").clone();
  let sizes = script.sizes.lock().expect("sizes").clone();
  let resumed = *script.resumed_to.lock().expect("resumed_to");
  let mut handled = 0;
  let mut crashed = false;
  let mut restarted = false;
  // Whether the run has resumed and handed out no message since.
  let mut since_resume = None;
  for row in script.rows.iter() {
    let action = row.action.as_str();
    handled += usize::from(action == "handle");
    crashed |= STOPS.contains(&action) || RESTARTS.contains(&action);
    restarted |= RESTARTS.contains(&action);
    if RESUMES.contains(&action) {
      since_resume = Some(true);
    } else if action == "handle" {
      since_resume = since_resume.map(|_| false);
    }
    let stashed = match (restarted_size, resumed) {
      | (Some(size), _) if restarted => size,
      | (_, Some((_, size))) if since_resume == Some(true) => size,
      | _ => handled.checked_sub(1).map_or(messages, |last| sizes[last]),
    };
    let actor = Observed {
      handlers: handlers[..handled.min(handlers.len())].to_vec(),
      post_stop: if crashed { post_stop } else { 0 },
      pre_restart: if crashed { pre_restart } else { 0 },
      stashed,
      resumed_to: match (since_resume, resumed) {
        | (Some(_), Some((id, _))) => id,
        | _ => 0,
      },
    };
    if actor != row.state {
      return Err(Box::new(Diverged { step: row.action.clone(), model: row.state.clone(), actor }));
    }
  }
  Ok(())
}

#[test]
fn stash_unstash_failure_replays_the_selected_runs() {
  let runs = runs(include_str!("stash_unstash_failure_traces.json"));
  assert_eq!(runs.len(), 14, "every run of the fixture is replayed");
  for (run, rows) in runs {
    if let Err(diverged) = replay(rows) {
      panic!("{run}: {diverged:?}");
    }
  }
}

// Replays a named run of a broken model's fixture, which must part from the
// actor at its failure, and hands both sides of that step to `parted`.
fn rejects(json: &str, run: &str, failure_step: &str, parted: impl Fn(&Observed, &Observed) -> bool) {
  let runs = runs(json);
  let (_, rows) = runs.into_iter().find(|(name, _)| name == run).expect("the broken run is present in the fixture");
  match replay(rows).map_err(|diverged| *diverged) {
    | Err(Diverged { step, model, actor }) if step == failure_step && parted(&model, &actor) => {},
    | Ok(()) => panic!("{run}: the actor follows the broken model"),
    | Err(diverged) => panic!("{run}: the replay must part at {failure_step}: {diverged:?}"),
  }
}

// Before #1713 the actor sent PostStop to the behavior it ran when the
// delivery began. The actor sends it to the behavior that failed.
#[test]
fn stash_unstash_failure_rejects_post_stop_to_the_behavior_the_delivery_began_with() {
  rejects(
    include_str!("stash_unstash_failure_ignores_the_kept_behavior_traces.json"),
    "failWhileUnstashingTest",
    "crash",
    |model, actor| model.post_stop == 1 && actor.post_stop == 4 && actor.pre_restart == 0,
  );
}

// Under restart supervision, the actor sends PreRestart to the behavior that
// failed while unstashing, not the behavior the delivery began with (#1906).
#[test]
fn stash_unstash_failure_rejects_pre_restart_to_the_behavior_the_delivery_began_with() {
  rejects(
    include_str!("stash_unstash_failure_ignores_the_kept_behavior_traces.json"),
    "failWhileUnstashingRestartTest",
    "crashRestart",
    |model, actor| model.pre_restart == 1 && actor.pre_restart == 4 && actor.post_stop == 0,
  );
}

// The broken stash keeps the behavior of every unstash, so a failure in a
// nested unstash reaches the innermost behavior. The actor sends PostStop to
// the outermost one, as Pekko's wrapped `UnstashException` does.
#[test]
fn stash_unstash_failure_rejects_post_stop_to_the_innermost_behavior() {
  rejects(
    include_str!("stash_unstash_failure_keeps_the_innermost_traces.json"),
    "failInNestedUnstashTest",
    "crash",
    |model, actor| model.post_stop == 3 && actor.post_stop == 2 && actor.pre_restart == 0,
  );
}

// Under restart supervision, a failure in a nested unstash sends PreRestart to
// the outermost behavior, not the innermost one (#1906).
#[test]
fn stash_unstash_failure_rejects_pre_restart_to_the_innermost_behavior() {
  rejects(
    include_str!("stash_unstash_failure_keeps_the_innermost_traces.json"),
    "failInNestedUnstashRestartTest",
    "crashRestart",
    |model, actor| model.pre_restart == 3 && actor.pre_restart == 2 && actor.post_stop == 0,
  );
}

// #2195: forgetting `kept` when `try_unstash` returns `Err(ActorError)` must
// diverge from the real actor, which keeps the active unstashed behavior.
#[test]
fn stash_unstash_failure_rejects_error_forgetting_kept_behavior() {
  rejects(
    include_str!("stash_unstash_failure_forgets_kept_on_error_traces.json"),
    "failByErrorWhileUnstashingTest",
    "failError",
    |model, actor| model.post_stop == 1 && actor.post_stop == 4 && actor.pre_restart == 0,
  );
  rejects(
    include_str!("stash_unstash_failure_forgets_kept_on_error_traces.json"),
    "failByErrorWhileUnstashingRestartTest",
    "failErrorRestart",
    |model, actor| model.pre_restart == 1 && actor.pre_restart == 4 && actor.post_stop == 0,
  );
}

// Under resume supervision the actor goes on with the behavior that failed
// while unstashing, not the behavior the delivery began with (#1295).
#[test]
fn stash_unstash_failure_rejects_resuming_with_the_behavior_the_delivery_began_with() {
  rejects(
    include_str!("stash_unstash_failure_resume_ignores_the_kept_behavior_traces.json"),
    "resumeWhileUnstashingTest",
    "crashResume",
    |model, actor| model.resumed_to == 1 && actor.resumed_to == 4,
  );
}

// Under resume supervision the stash keeps the messages the failed unstash
// did not hand out (#1295).
#[test]
fn stash_unstash_failure_rejects_a_resume_that_drops_the_stash() {
  rejects(
    include_str!("stash_unstash_failure_resume_drops_the_stash_traces.json"),
    "resumeInNestedUnstashTest",
    "crashResume",
    |model, actor| model.stashed == 0 && actor.stashed == 2,
  );
}

// A restart starts over with the new, empty stash of the initial behavior,
// not the stash the failed behavior left (#1295).
#[test]
fn stash_unstash_failure_rejects_a_restart_that_keeps_the_stash() {
  rejects(
    include_str!("stash_unstash_failure_restart_keeps_the_stash_traces.json"),
    "failWhileUnstashingRestartTest",
    "crashRestart",
    |model, actor| model.stashed == 1 && actor.stashed == 0,
  );
}
