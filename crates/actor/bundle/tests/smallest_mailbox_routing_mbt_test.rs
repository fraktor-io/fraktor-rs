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

//! 1:1 MBT replay of `../kernel/specs/interface/smallest_mailbox_routing_contract.qnt` (#2671) against
//! `SmallestMailboxRoutingLogic` over the routees of a real `ActorSystem`.
//!
//! A `send` selects with the logic and tells the pick, as `Router.route`
//! does. A `send` with no routee goes through a real smallest-mailbox pool
//! of no routee, which sends to dead letters. A `terminate(i)` stops routee
//! `i`, and a `kill(i)` tells it `Kill`: it fails, its mailbox is suspended,
//! and its supervisor stops it, so its mailbox closes while suspended. A
//! `process(i)` lets routee `i` take its next message, and the steps up to
//! `finish(i)` replay inside that `receive`, where the routee is processing.
//! The system runs its actors on the calling thread, so a step never runs the
//! other routees, and the replay cannot replay a step after `finish` (the
//! system then drains every mailbox) nor a `process`, `terminate` or `kill`
//! while another routee holds messages.
//!
//! `suspendedTest` and `suspendedThenStoppedTest` are not replayed: nothing
//! public suspends a live routee's mailbox. `quint test` and Quint Verify
//! check them, `killedFirstTest` replays a routee closed while suspended, and
//! the kernel's unit tests check the score of a suspended mailbox.

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Kill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::selection::SelectedRoutee;
use fraktor_actor_kernel::kernel::routing::Routee;
use fraktor_actor_kernel::kernel::routing::RoutingLogic;
use fraktor_actor_kernel::kernel::routing::SmallestMailboxRoutingLogic;
use serde::Deserialize;

#[derive(Clone, Debug, Deserialize)]
struct Load {
  closed: bool,
  suspended: bool,
  processing: bool,
  queued: i64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Step {
  action: String,
  loads: Vec<Load>,
  dead_letters: i64,
  last_pick: i64,
}

/// Where a replay leaves the model: a variable the system shows differently at a
/// step, or a step the replay cannot drive.
#[derive(Debug, PartialEq, Eq)]
enum Departure {
  Diverged { step: usize, action: String, variable: &'static str, actual: String, model: String },
  CannotReplay(String),
}

type Replayed = Result<(), Box<Departure>>;

fn diverged(
  step: usize,
  action: &str,
  variable: &'static str,
  actual: impl ToString,
  model: impl ToString,
) -> Box<Departure> {
  Box::new(Departure::Diverged {
    step,
    action: action.to_owned(),
    variable,
    actual: actual.to_string(),
    model: model.to_string(),
  })
}

fn cannot_replay(why: String) -> Box<Departure> {
  Box::new(Departure::CannotReplay(why))
}

/// The message the replay routes and sends.
struct Token;

/// The steps a routee replays while it processes its next message.
type Block = Box<dyn FnOnce() + Send>;

/// Load state observed at the `ScriptedRoutee` boundary.
#[derive(Default)]
struct Observed {
  processing: Vec<bool>,
  received: Vec<i64>,
}

struct ProcessingGuard {
  index: usize,
  observed: Arc<Mutex<Observed>>,
}

impl Drop for ProcessingGuard {
  fn drop(&mut self) {
    self.observed.lock().unwrap().processing[self.index] = false;
  }
}

/// A routee that records received `Token` counts and active processing windows,
/// running the pending block when it is its own.
struct ScriptedRoutee {
  index: usize,
  pending: Arc<Mutex<Option<(usize, Block)>>>,
  observed: Arc<Mutex<Observed>>,
}

impl Actor for ScriptedRoutee {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if !message.is::<Token>() {
      return Ok(());
    }
    {
      let mut observed = self.observed.lock().unwrap();
      observed.received[self.index] += 1;
      observed.processing[self.index] = true;
    }
    let _guard = ProcessingGuard { index: self.index, observed: Arc::clone(&self.observed) };
    let block = {
      let mut pending = self.pending.lock().unwrap();
      match pending.take() {
        | Some((index, block)) if index == self.index => Some(block),
        | other => {
          *pending = other;
          None
        },
      }
    };
    if let Some(block) = block {
      block();
    }
    Ok(())
  }
}

/// What the steps inside and outside a `receive` share.
#[derive(Clone)]
struct Routees {
  refs: Arc<Vec<ActorRef>>,
  logic: Arc<SmallestMailboxRoutingLogic>,
  dead_letters: ActorRef,
  lost: Arc<Mutex<i64>>,
  observed: Arc<Mutex<Observed>>,
  enqueue_copies: usize,
}

impl Routees {
  fn send(&self) -> i64 {
    let routees: Vec<Routee> = self.refs.iter().cloned().map(Routee::ActorRef).collect();
    match self.logic.select(&Message::new(Token), &routees) {
      | SelectedRoutee::One(Routee::ActorRef(picked)) => {
        picked.tell(Token, self.dead_letters.clone());
        self.refs.iter().position(|routee| routee == picked).map_or(-2, |index| index as i64)
      },
      | SelectedRoutee::None => -1,
      | other => panic!("the logic picked a routee the replay did not give it: {other:?}"),
    }
  }

  fn enqueue(&self, index: usize) {
    for _ in 0..self.enqueue_copies {
      self.refs[index].tell(Token, self.dead_letters.clone());
    }
  }

  /// Replays a step that the routees take wherever they run.
  fn replay_inline(&self, at: usize, step: &Step) -> Replayed {
    if step.action == "send" {
      let pick = self.send();
      if pick != step.last_pick {
        return Err(diverged(at, &step.action, "lastPick", pick, step.last_pick));
      }
    } else if step.action.starts_with("enqueue(") {
      self.enqueue(argument(&step.action));
    } else {
      return Err(cannot_replay(format!("step {at} {} cannot run while a routee processes", step.action)));
    }
    self.check_step_state(at, step)
  }

  fn check_step_state(&self, at: usize, step: &Step) -> Replayed {
    self.check_dead_letters(at, step)?;
    self.check_stopped(at, step)?;
    self.check_processing(at, step)
  }

  fn check_dead_letters(&self, at: usize, step: &Step) -> Replayed {
    let lost = *self.lost.lock().unwrap();
    if lost != step.dead_letters {
      return Err(diverged(at, &step.action, "deadLetters", lost, step.dead_letters));
    }
    Ok(())
  }

  fn check_stopped(&self, at: usize, step: &Step) -> Replayed {
    for (index, (routee, load)) in self.refs.iter().zip(&step.loads).enumerate() {
      let action = format!("{} (routee {index})", step.action);
      if routee.is_mailbox_closed() != load.closed {
        return Err(diverged(at, &action, "loads[].closed", routee.is_mailbox_closed(), load.closed));
      }
      if routee.is_mailbox_suspended() != load.suspended {
        return Err(diverged(at, &action, "loads[].suspended", routee.is_mailbox_suspended(), load.suspended));
      }
    }
    Ok(())
  }

  fn check_processing(&self, at: usize, step: &Step) -> Replayed {
    let observed = self.observed.lock().unwrap();
    for (index, load) in step.loads.iter().enumerate() {
      let actual = observed.processing[index];
      if actual != load.processing {
        let action = format!("{} (routee {index})", step.action);
        return Err(diverged(at, &action, "loads[].processing", actual, load.processing));
      }
    }
    Ok(())
  }

  fn check_queued_after_drain(&self, at: usize, step: &Step, processed: &[i64]) -> Replayed {
    let observed = self.observed.lock().unwrap();
    for (index, load) in step.loads.iter().enumerate() {
      let actual_queued = observed.received[index] - processed[index];
      if actual_queued != load.queued {
        let action = format!("{} (routee {index})", step.action);
        return Err(diverged(at, &action, "loads[].queued", actual_queued, load.queued));
      }
    }
    Ok(())
  }
}

fn argument(action: &str) -> usize {
  let start = action.find('(').expect("open paren") + 1;
  let end = action.find(')').expect("close paren");
  action[start..end].trim().parse().expect("usize argument")
}

/// The system, its routees, and the block a routee replays while it processes.
struct Replay {
  system: ActorSystem,
  routees: Option<Routees>,
  pool: Option<ActorRef>,
  pending: Arc<Mutex<Option<(usize, Block)>>>,
  lost: Arc<Mutex<i64>>,
  observed: Arc<Mutex<Observed>>,
  enqueue_copies: usize,
}

impl Replay {
  fn new(enqueue_copies: usize) -> Self {
    let mut system = ActorSystem::new("SmallestMailboxRoutingMbt", Arc::new(ChannelBoundary::new()));
    let lost = Arc::new(Mutex::new(0));
    let counter = system.function_ref("lost-tokens", {
      let lost = Arc::clone(&lost);
      move |_, message: Message| {
        if message.downcast_ref::<DeadLetter>().is_some_and(|letter| letter.message().is::<Token>()) {
          *lost.lock().unwrap() += 1;
        }
      }
    });
    assert!(system.event_stream().subscribe(Some(counter), EventClass::of::<DeadLetter>()));
    Self { system, routees: None, pool: None, pending: Arc::default(), lost, observed: Arc::default(), enqueue_copies }
  }

  fn setup(&mut self, count: usize) {
    *self.observed.lock().unwrap() = Observed { processing: vec![false; count], received: vec![0; count] };
    let refs = (0..count)
      .map(|index| {
        let pending = Arc::clone(&self.pending);
        let observed = Arc::clone(&self.observed);
        self.system.actor_of(Props::new(move || ScriptedRoutee {
          index,
          pending: Arc::clone(&pending),
          observed: Arc::clone(&observed),
        }))
      })
      .collect();
    if count == 0 {
      let props = Props::new(|| ScriptedRoutee { index: 0, pending: Arc::default(), observed: Arc::default() })
        .with_router(RouterConfig::new(PoolKind::SmallestMailbox, 0));
      self.pool = Some(self.system.actor_of(props));
    }
    self.system.run_until_idle();
    self.routees = Some(Routees {
      refs: Arc::new(refs),
      logic: Arc::new(SmallestMailboxRoutingLogic::new()),
      dead_letters: self.system.dead_letters(),
      lost: Arc::clone(&self.lost),
      observed: Arc::clone(&self.observed),
      enqueue_copies: self.enqueue_copies,
    });
  }

  fn routees(&self, at: usize) -> Result<&Routees, Box<Departure>> {
    self.routees.as_ref().ok_or_else(|| cannot_replay(format!("step {at} comes before setup")))
  }

  /// Stops routee `index` (`terminate`) or tells it `Kill` (`kill`), and runs
  /// the system until the routee has stopped.
  fn stop(&mut self, at: usize, before: &Step, index: usize, kill: bool) -> Replayed {
    if before.loads.iter().any(|load| load.queued > 0) {
      return Err(cannot_replay(format!("step {at} stops a routee while the system would drain the others")));
    }
    let routee = self.routees(at)?.refs[index].clone();
    if kill {
      routee.tell(Kill, self.system.dead_letters());
    } else {
      self.system.stop(&routee);
    }
    self.system.run_until_idle();
    Ok(())
  }

  /// Sends through the pool of no routee, which sends to dead letters.
  fn send_to_empty_pool(&mut self, at: usize) -> Replayed {
    let pool = self.pool.clone().ok_or_else(|| cannot_replay(format!("step {at} sends to routees, not to a pool")))?;
    pool.tell(Token, self.system.dead_letters());
    self.system.run_until_idle();
    Ok(())
  }

  /// Replays `process(i)` and the steps after it up to `finish(i)`, the last
  /// steps of the run, inside routee `i`'s `receive`.
  fn process(&mut self, at: usize, steps: &[Step], index: usize, processed: &mut [i64]) -> Replayed {
    let before = &steps[at - 1];
    if before.loads.iter().enumerate().any(|(other, load)| other != index && load.queued > 0) {
      return Err(cannot_replay(format!("step {at} runs routee {index} while another routee holds messages")));
    }
    let last_at = steps.len() - 1;
    if steps[last_at].action != format!("finish({index})") {
      return Err(cannot_replay(format!("step {at}: the run must end with finish({index})")));
    }
    processed[index] += 1;
    let routees = self.routees(at)?.clone();
    let entry_step = steps[at].clone();
    let inline_steps: Vec<Step> = steps[at + 1..last_at].to_vec();
    let outcome: Arc<Mutex<Option<Replayed>>> = Arc::default();
    let replayed = {
      let outcome = Arc::clone(&outcome);
      let routees = routees.clone();
      move || {
        let result = routees.check_step_state(at, &entry_step).and_then(|()| {
          inline_steps.iter().enumerate().try_for_each(|(offset, step)| routees.replay_inline(at + 1 + offset, step))
        });
        *outcome.lock().unwrap() = Some(result);
      }
    };
    *self.pending.lock().unwrap() = Some((index, Box::new(replayed)));
    self.system.run_until_idle();
    let result = outcome
      .lock()
      .unwrap()
      .take()
      .unwrap_or_else(|| Err(diverged(at, &steps[at].action, "loads[].processing", "never processed", "processing")));
    result?;
    routees.check_step_state(last_at, &steps[last_at])?;
    routees.check_queued_after_drain(last_at, &steps[last_at], processed)
  }
}

fn replay(steps: &[Step]) -> Replayed {
  replay_with(steps, 1)
}

fn replay_with(steps: &[Step], enqueue_copies: usize) -> Replayed {
  let mut replay = Replay::new(enqueue_copies);
  let mut processed = Vec::new();
  for (at, step) in steps.iter().enumerate() {
    let action = step.action.as_str();
    if action == "init" {
      continue;
    } else if action.starts_with("setup(") {
      let count = argument(action);
      processed = vec![0; count];
      replay.setup(count);
    } else if action.starts_with("terminate(") {
      replay.stop(at, &steps[at - 1], argument(action), false)?;
    } else if action.starts_with("kill(") {
      replay.stop(at, &steps[at - 1], argument(action), true)?;
    } else if action == "send" && replay.pool.is_some() {
      replay.send_to_empty_pool(at)?;
    } else if action.starts_with("process(") {
      return replay.process(at, steps, argument(action), &mut processed);
    } else {
      replay.routees(at)?.replay_inline(at, step)?;
    }
    replay.routees(at)?.check_step_state(at, step)?;
  }
  if let (Some(last), Some(routees)) = (steps.last(), replay.routees.clone()) {
    replay.system.run_until_idle();
    let last_at = steps.len() - 1;
    routees.check_step_state(last_at, last)?;
    routees.check_queued_after_drain(last_at, last, &processed)?;
  }
  Ok(())
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  idle_actor_test: Vec<Step>,
  idle_over_processing_test: Vec<Step>,
  idle_head_over_processing_test: Vec<Step>,
  fewest_queued_test: Vec<Step>,
  empty_pool_test: Vec<Step>,
  terminated_first_test: Vec<Step>,
  all_terminated_test: Vec<Step>,
  killed_first_test: Vec<Step>,
}

fn traces(json: &str) -> Traces {
  itf::from_str(json).expect("parse traces")
}

#[test]
fn smallest_mailbox_routing_matches_quint_spec() {
  let traces = traces(include_str!("smallest_mailbox_routing_traces.json"));
  for (name, steps) in [
    ("idleActorTest", &traces.idle_actor_test),
    ("idleOverProcessingTest", &traces.idle_over_processing_test),
    ("idleHeadOverProcessingTest", &traces.idle_head_over_processing_test),
    ("fewestQueuedTest", &traces.fewest_queued_test),
    ("emptyPoolTest", &traces.empty_pool_test),
    ("terminatedFirstTest", &traces.terminated_first_test),
    ("allTerminatedTest", &traces.all_terminated_test),
    ("killedFirstTest", &traces.killed_first_test),
  ] {
    assert!(!steps.is_empty(), "{name} must not be empty");
    replay(steps).unwrap_or_else(|err| panic!("positive trace {name} failed: {err:?}"));
  }
}

fn assert_parts_at_send(steps: &[Step], step: usize, actual: i64, model: i64) {
  assert_eq!(
    replay(steps),
    Err(diverged(step, &steps[step].action, "lastPick", actual, model)),
    "the replay must part from the mutant at its first wrong pick"
  );
}

/// #2671: the mutant scores a stopped routee as suspended and picks the live
/// routee behind it; the logic picks the stopped routee that scores 0.
#[test]
fn smallest_mailbox_routing_rejects_a_stopped_routee_scored_as_suspended() {
  let traces = traces(include_str!("smallest_mailbox_routing_closed_as_suspended_traces.json"));
  let steps = &traces.terminated_first_test;
  assert_eq!(steps[6].last_pick, 1, "the mutant passes over the stopped head");
  assert_parts_at_send(steps, 6, 0, 1);
}

/// The mutant skips the live, empty head and picks the processing routee
/// behind it; the logic picks the head that scores 0.
#[test]
fn smallest_mailbox_routing_rejects_skipping_the_idle_head() {
  let traces = traces(include_str!("smallest_mailbox_routing_skips_head_traces.json"));
  let steps = &traces.idle_head_over_processing_test;
  assert_eq!(steps[5].last_pick, 1, "the mutant picks the processing routee");
  assert_parts_at_send(steps, 5, 0, 1);
}

/// The mutant keeps the first pass's proposal without counting the messages;
/// the logic counts them in the second pass and picks the shortest mailbox.
#[test]
fn smallest_mailbox_routing_rejects_a_first_pass_only_scan() {
  let traces = traces(include_str!("smallest_mailbox_routing_shallow_only_traces.json"));
  let steps = &traces.fewest_queued_test;
  assert_eq!(steps[7].last_pick, 0, "the mutant keeps the first routee");
  assert_parts_at_send(steps, 7, 1, 0);
}

/// #2671: the mutant reads a closed mailbox's suspend count before it reads
/// it as closed, and picks the live routee behind a routee stopped by `Kill`;
/// the logic picks the stopped routee, which scores 0.
#[test]
fn smallest_mailbox_routing_rejects_reading_suspended_before_closed() {
  let traces = traces(include_str!("smallest_mailbox_routing_suspended_first_traces.json"));
  let steps = &traces.killed_first_test;
  assert!(steps[2].loads[0].closed && steps[2].loads[0].suspended, "the killed routee closes while suspended");
  assert_eq!(steps[4].last_pick, 1, "the mutant passes over the killed head");
  assert_parts_at_send(steps, 4, 0, 1);
}

/// Negative control for the harness's load observation: double-enqueueing
/// preserves every `lastPick` in `fewestQueuedTest`, yet the drain boundary
/// detects the extra received tokens against the model's `loads[].queued`.
#[test]
fn smallest_mailbox_routing_rejects_double_enqueue_load_drift() {
  let traces = traces(include_str!("smallest_mailbox_routing_traces.json"));
  let steps = &traces.fewest_queued_test;
  let last_at = steps.len() - 1;
  assert_eq!(
    replay_with(steps, 2),
    Err(diverged(last_at, "send (routee 0)", "loads[].queued", 4, 2)),
    "the drain boundary must reject extra tokens enqueued to a routee"
  );
}

/// Negative control for the harness's processing-window observation: a model
/// trace claiming the active routee is not processing inside `process(0)` is
/// rejected at the `ScriptedRoutee::receive` boundary.
#[test]
fn smallest_mailbox_routing_rejects_processing_state_mismatch() {
  let traces = traces(include_str!("smallest_mailbox_routing_traces.json"));
  let mut steps = traces.idle_over_processing_test;
  let process_at = steps.iter().position(|step| step.action == "process(0)").expect("process(0) step");
  steps[process_at].loads[0].processing = false;
  assert_eq!(
    replay(&steps),
    Err(diverged(process_at, "process(0) (routee 0)", "loads[].processing", true, false)),
    "the receive boundary must reject a mismatched processing flag"
  );
}
