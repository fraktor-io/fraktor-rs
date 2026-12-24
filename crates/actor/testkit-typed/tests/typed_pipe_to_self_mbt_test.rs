// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! MBT replay of `crates/actor/typed/specs/typed_pipe_to_self.qnt`
//! (#2468) against `ActorContext::pipe_to_self` in `fraktor-actor-typed`.
//!
//! A typed parent starts the actor the runs follow as its child, supervised
//! with `restart` on `TestException`. The actor pipes futures the test
//! controls: one that is ready when it is piped, or one whose source the test
//! completes, wakes, makes wake itself while it is polled, or abandons by
//! dropping its waker. The function maps the result to a message, or panics
//! for `MapFails`. The test drives the system to rest after each action and
//! compares what it observes with the run's state. `completeBehindStop`
//! completes the source and stops the actor with `ActorSystem::stop`, which
//! sends a child `Terminate` directly, before it drives the system, so the
//! stop is handled before the result.
//!
//! Every step is checked where it stops: each action ends with the system at
//! rest and the future polled on the test thread, so no step is merged with
//! the next or left out.

use std::collections::BTreeMap;
use std::future::{ready, Future};
use std::panic::panic_any;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use fraktor_actor::adaptor::std_dispatcher_prerequisites;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::scheduler::{InlineTaskExecutor, TaskExecutor};
use fraktor_actor_kernel::kernel::actor::setup::BootstrapSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::DeadLetter, Actor, ActorContext as ClassicActorContext, Props as ClassicProps,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed::actor_ref::ActorRef;
use fraktor_actor_typed::adapter::{classic::ClassicActorSystemOps, typed::TypedActorRefOps};
use fraktor_actor_typed::behavior::{Behavior, Behaviors, Signal, SupervisorStrategy};
use fraktor_actor_typed::context::{ActorContext, PipedFailure};
use fraktor_actor_typed::props::Props;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit_typed::{ManualTime, TestException};
use serde::Deserialize;

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
  status: String,
  starts: usize,
  handled: Vec<String>,
  signals: Vec<String>,
  polls: usize,
  live: usize,
  map_runs: usize,
  dead_lettered: usize,
}

#[derive(Deserialize)]
struct Frame {
  action: String,
  status: String,
  starts: usize,
  handled: Vec<String>,
  signals: Vec<String>,
  polls: usize,
  live: usize,
  #[serde(rename = "mapRuns")]
  map_runs: usize,
  #[serde(rename = "deadLettered")]
  dead_lettered: usize,
}

#[derive(Clone, Copy, Debug)]
enum Outcome {
  Ok,
  Ko,
  MapFails,
}

impl Outcome {
  fn parse(argument: &str) -> Self {
    match argument {
      | "Ok" => Self::Ok,
      | "Ko" => Self::Ko,
      | "MapFails" => Self::MapFails,
      | other => panic!("unknown outcome: {other}"),
    }
  }

  fn result(self) -> Result<&'static str, TestException> {
    match self {
      | Self::Ok => Ok("ok"),
      | Self::Ko => Err(TestException::new("ko")),
      | Self::MapFails => Ok("map-fails"),
    }
  }
}

enum Command {
  PipeReady(Outcome),
  PipePending,
  Message,
  Mapped(&'static str),
}

/// The source of the pending future the actor piped last.
#[derive(Default)]
struct Source {
  result: Mutex<Option<Outcome>>,
  wake_while_polled: AtomicBool,
  waker: Mutex<Option<Waker>>,
}

impl Source {
  fn take_waker(&self) -> Option<Waker> {
    self.waker.lock().unwrap().take()
  }

  fn wake(&self) {
    if let Some(waker) = self.take_waker() {
      waker.wake();
    }
  }

  fn complete(&self, outcome: Outcome) {
    *self.result.lock().unwrap() = Some(outcome);
    self.wake();
  }
}

#[derive(Default)]
struct Shared {
  actor: Mutex<Option<ActorRef<Command>>>,
  source: Mutex<Option<Arc<Source>>>,
  starts: AtomicUsize,
  handled: Mutex<Vec<String>>,
  signals: Mutex<Vec<String>>,
  polls: AtomicUsize,
  live: AtomicUsize,
  map_runs: AtomicUsize,
  actor_path: Mutex<Option<ActorPath>>,
  dead_lettered: AtomicUsize,
  squatted: AtomicUsize,
}

impl Shared {
  fn actor(&self) -> ActorRef<Command> {
    self.actor.lock().unwrap().clone().expect("the parent started the actor")
  }

  fn source(&self) -> Arc<Source> {
    self.source.lock().unwrap().clone().expect("the actor piped a pending future")
  }
}

/// A piped future that counts its polls and whether it is still alive.
struct Piped {
  shared: Arc<Shared>,
  source: Arc<Source>,
}

impl Piped {
  fn new(shared: &Arc<Shared>, source: Arc<Source>) -> Self {
    shared.live.fetch_add(1, Ordering::SeqCst);
    Self { shared: Arc::clone(shared), source }
  }
}

impl Future for Piped {
  type Output = Result<&'static str, TestException>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    self.shared.polls.fetch_add(1, Ordering::SeqCst);
    if self.source.wake_while_polled.swap(false, Ordering::SeqCst) {
      context.waker().wake_by_ref();
      return Poll::Pending;
    }
    if let Some(outcome) = self.source.result.lock().unwrap().take() {
      return Poll::Ready(outcome.result());
    }
    let previous = self.source.waker.lock().unwrap().replace(context.waker().clone());
    drop(previous);
    Poll::Pending
  }
}

impl Drop for Piped {
  fn drop(&mut self) {
    self.shared.live.fetch_sub(1, Ordering::SeqCst);
  }
}

fn map_result(
  shared: Arc<Shared>,
) -> impl FnOnce(Result<&'static str, PipedFailure<TestException>>) -> Command + Send + 'static {
  move |result| {
    shared.map_runs.fetch_add(1, Ordering::SeqCst);
    match result {
      | Ok("map-fails") => panic_any(TestException::new("map fails")),
      | Ok(label) => Command::Mapped(label),
      | Err(_) => Command::Mapped("ko"),
    }
  }
}

/// The actor: counts its starts, pipes what it is told to, and records the
/// messages it handles and the signal `PreRestart`.
fn actor(shared: Arc<Shared>) -> Behavior<Command> {
  Behaviors::supervise(Behaviors::setup(move |_context| {
    shared.starts.fetch_add(1, Ordering::SeqCst);
    let on_message = Arc::clone(&shared);
    let on_signal = Arc::clone(&shared);
    Behaviors::receive_with_signal(
      move |context: &mut dyn ActorContext<Command>, command| {
        match command {
          | Command::PipeReady(outcome) => {
            let source = Source::default();
            *source.result.lock().unwrap() = Some(outcome);
            context.pipe_to_self(Piped::new(&on_message, Arc::new(source)), map_result(Arc::clone(&on_message)));
          },
          | Command::PipePending => {
            let source = Arc::new(Source::default());
            *on_message.source.lock().unwrap() = Some(Arc::clone(&source));
            context.pipe_to_self(Piped::new(&on_message, source), map_result(Arc::clone(&on_message)));
          },
          | Command::Message => on_message.handled.lock().unwrap().push("message".to_owned()),
          | Command::Mapped(label) => on_message.handled.lock().unwrap().push(label.to_owned()),
        }
        Behaviors::same()
      },
      move |_context, signal| {
        if matches!(signal, Signal::PreRestart) {
          on_signal.signals.lock().unwrap().push("PreRestart".to_owned());
        }
        Behaviors::unhandled()
      },
    )
  }))
  .on_failure::<TestException>(SupervisorStrategy::restart())
}

fn parent(shared: Arc<Shared>) -> Behavior<()> {
  Behaviors::setup(move |context| {
    let child = context.spawn(actor(Arc::clone(&shared)), "piping");
    *shared.actor.lock().unwrap() = Some(child);
    Behaviors::empty()
  })
}

/// Counts the piped results that reach dead letters: the `AdaptMessage`s
/// addressed to the actor.
struct DeadLetterCounter {
  shared: Arc<Shared>,
}

impl Actor for DeadLetterCounter {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(dead) = message.downcast_ref::<DeadLetter>() {
      let to_actor = self.shared.actor_path.lock().unwrap().as_ref() == Some(&dead.recipient().path());
      if to_actor && dead.message().payload_type_name().contains("AdaptMessage") {
        self.shared.dead_lettered.fetch_add(1, Ordering::SeqCst);
      }
    }
    Ok(())
  }
}

/// Takes the poller's name first and counts what it is handed.
struct Squatter {
  shared: Arc<Shared>,
}

impl Actor for Squatter {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.shared.squatted.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

fn parse_call<'a>(action: &'a str, name: &str) -> Option<&'a str> {
  action.strip_prefix(name)?.strip_prefix('(')?.strip_suffix(')')
}

struct Harness {
  spec: Option<FraktorSpec>,
  shared: Arc<Shared>,
  kept: Option<Waker>,
  poller_name: &'static str,
}

impl Harness {
  fn new(inline: bool) -> Self {
    let mut spec = if inline {
      let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor);
      // The clock stands still, so no tick runs the woken poll before the step ends the system.
      let setup = ManualTime::config()
        .with_setup(std_dispatcher_prerequisites())
        .with_setup(BootstrapSetup::new().with_default_execution_context(executor));
      FraktorSpec::with_setup("TypedPipeToSelfMbt", setup)
    } else {
      FraktorSpec::new("TypedPipeToSelfMbt")
    };
    let shared = Arc::new(Shared::default());
    let counted = Arc::clone(&shared);
    let counter =
      spec.system_mut().actor_of(ClassicProps::new(move || DeadLetterCounter { shared: Arc::clone(&counted) }));
    spec.system().event_stream().subscribe(Some(counter), EventClass::of::<DeadLetter>());
    spec.system_mut().spawn_anonymous(parent(Arc::clone(&shared)), &Props::empty());
    spec.system_mut().run_until_idle();
    let path = shared.actor().path().clone();
    *shared.actor_path.lock().unwrap() = Some(path);
    Self { spec: Some(spec), shared, kept: None, poller_name: "pipe-to-self" }
  }

  fn stop_actor(&mut self) {
    let classic = self.shared.actor().to_classic().expect("the actor runs in a kernel system");
    self.spec.as_mut().expect("the system is still alive").system_mut().stop(&classic);
  }

  fn step(&mut self, action: &str) {
    if let Some(outcome) = parse_call(action, "pipeReady") {
      self.shared.actor().tell(Command::PipeReady(Outcome::parse(outcome)));
    } else if let Some(outcome) = parse_call(action, "completeReentrant") {
      let source = self.shared.source();
      source.wake_while_polled.store(true, Ordering::SeqCst);
      source.complete(Outcome::parse(outcome));
    } else if let Some(outcome) = parse_call(action, "completeBehindStop") {
      self.shared.source().complete(Outcome::parse(outcome));
      self.stop_actor();
    } else if let Some(outcome) = parse_call(action, "complete") {
      self.shared.source().complete(Outcome::parse(outcome));
    } else {
      match action {
        | "init" => {},
        | "pipePending" => self.shared.actor().tell(Command::PipePending),
        | "wakeSpurious" => self.shared.source().wake(),
        | "takePollerName" => {
          let squatting = Arc::clone(&self.shared);
          self
            .spec
            .as_ref()
            .expect("the system is still alive")
            .system()
            .downgrade()
            .system_actor_of(ClassicProps::new(move || Squatter { shared: Arc::clone(&squatting) }), "pipe-to-self")
            .expect("the name is free before the first pipe");
          self.poller_name = "pipe-to-self-1";
        },
        | "stopSystem" => {
          let actor = self.shared.actor().to_classic().expect("the actor runs in a kernel system");
          let poller_path = actor.path().root().with_child("system").with_child(self.poller_name);
          let spec = self.spec.as_mut().expect("the system is still alive");
          let poller = spec.system().resolve_actor_ref(&poller_path);
          spec.system_mut().stop(&poller);
        },
        | "wakeAfterStop" => {
          let kept = self.shared.source().take_waker().expect("the source kept the waker of the future it piped");
          kept.wake_by_ref();
          self.kept = Some(kept);
        },
        | "wakeTwice" => {
          let waker = self.shared.source().take_waker().expect("the pending future registered its waker");
          waker.wake_by_ref();
          waker.wake_by_ref();
        },
        | "stopActor" => self.stop_actor(),
        | "dropSource" => drop(self.shared.source().take_waker()),
        | "dropScheduledRun" => {
          let waker = self.shared.source().take_waker().expect("the pending future registered its waker");
          waker.wake_by_ref();
          self.kept = Some(waker);
          if let Some(mut spec) = self.spec.take() {
            spec.terminate();
          }
        },
        | "tellMessage" => self.shared.actor().tell(Command::Message),
        | other => panic!("unknown action: {other}"),
      }
    }
    if let Some(spec) = self.spec.as_mut() {
      spec.system_mut().run_until_idle();
    }
  }

  fn observe(&self) -> Snapshot {
    assert_eq!(
      self.shared.squatted.load(Ordering::SeqCst),
      0,
      "the actor that took the poller's name was handed a message"
    );
    let classic = self.shared.actor().to_classic().expect("the actor runs in a kernel system");
    Snapshot {
      status: if classic.is_terminated() { "stopped" } else { "running" }.to_owned(),
      starts: self.shared.starts.load(Ordering::SeqCst),
      handled: self.shared.handled.lock().unwrap().clone(),
      signals: self.shared.signals.lock().unwrap().clone(),
      polls: self.shared.polls.load(Ordering::SeqCst),
      live: self.shared.live.load(Ordering::SeqCst),
      map_runs: self.shared.map_runs.load(Ordering::SeqCst),
      dead_lettered: self.shared.dead_lettered.load(Ordering::SeqCst),
    }
  }

  fn finish(mut self) {
    if let Some(mut spec) = self.spec.take() {
      spec.terminate();
    }
  }
}

/// Where a replay left the run: the run, the step, its action, and the
/// states expected and observed.
type Divergence = Box<(String, usize, String, Snapshot, Snapshot)>;

fn replay(json: &str) -> Result<(), Divergence> {
  let traces: BTreeMap<String, Vec<Frame>> = serde_json::from_str(json).expect("valid trace json");
  for (name, frames) in traces {
    let inline = frames.iter().any(|frame| frame.action == "dropScheduledRun");
    let mut harness = Harness::new(inline);
    for (index, frame) in frames.into_iter().enumerate() {
      harness.step(&frame.action);
      let actual = harness.observe();
      let expected = Snapshot {
        status: frame.status,
        starts: frame.starts,
        handled: frame.handled,
        signals: frame.signals,
        polls: frame.polls,
        live: frame.live,
        map_runs: frame.map_runs,
        dead_lettered: frame.dead_lettered,
      };
      if actual != expected {
        harness.finish();
        return Err(Box::new((name, index, frame.action, expected, actual)));
      }
    }
    harness.finish();
  }
  Ok(())
}

#[test]
fn typed_pipe_to_self_replays_the_runs() {
  let json = include_str!("typed_pipe_to_self_traces.json");
  if let Err(divergence) = replay(json) {
    let (run, step, action, expected, actual) = *divergence;
    panic!("run {run} diverged at step {step} ({action}): expected {expected:?}, got {actual:?}");
  }
}

#[test]
fn typed_pipe_to_self_rejects_a_poller_that_loses_a_wake_during_a_poll() {
  let json = include_str!("typed_pipe_to_self_loses_wake_during_poll_traces.json");
  let divergence = replay(json).expect_err("loses_wake_during_poll mutant must diverge from the poller");
  assert_eq!(divergence.2, "completeReentrant(Ok)");
  assert_eq!((divergence.3.handled.len(), divergence.4.handled.len()), (0, 1));
}

#[test]
fn typed_pipe_to_self_rejects_a_function_run_outside_the_actor() {
  let json = include_str!("typed_pipe_to_self_maps_outside_the_actor_traces.json");
  let divergence = replay(json).expect_err("maps_outside_the_actor mutant must diverge from pipe_to_self");
  assert_eq!(divergence.2, "completeBehindStop(Ok)");
  assert_eq!((divergence.3.map_runs, divergence.4.map_runs), (1, 0));
}

#[test]
fn typed_pipe_to_self_rejects_a_poller_that_keeps_the_done_future() {
  let json = include_str!("typed_pipe_to_self_keeps_the_done_future_traces.json");
  let divergence = replay(json).expect_err("keeps_the_done_future mutant must diverge from the poller");
  assert_eq!(divergence.2, "pipeReady(Ok)");
  assert_eq!((divergence.3.live, divergence.4.live), (1, 0));
}

#[test]
fn typed_pipe_to_self_rejects_a_map_failure_that_skips_supervision() {
  let json = include_str!("typed_pipe_to_self_map_failure_skips_supervision_traces.json");
  let divergence = replay(json).expect_err("map_failure_skips_supervision mutant must diverge from pipe_to_self");
  assert_eq!(divergence.2, "complete(MapFails)");
  assert_eq!((divergence.3.starts, divergence.4.starts), (1, 2));
}

#[test]
fn typed_pipe_to_self_rejects_a_poller_that_keeps_the_future_at_system_stop() {
  let json = include_str!("typed_pipe_to_self_keeps_the_future_at_system_stop_traces.json");
  let divergence = replay(json).expect_err("keeps_the_future_at_system_stop mutant must diverge from the poller");
  assert_eq!(divergence.2, "stopSystem");
  assert_eq!((divergence.3.live, divergence.4.live), (1, 0));
}

#[test]
fn typed_pipe_to_self_rejects_a_stop_that_releases_only_with_the_pollers_name() {
  let json = include_str!("typed_pipe_to_self_releases_only_with_the_pollers_name_traces.json");
  let divergence = replay(json).expect_err("releases_only_with_the_pollers_name mutant must diverge from the poller");
  assert_eq!(divergence.2, "stopSystem");
  assert_eq!((divergence.3.live, divergence.4.live), (1, 0));
}

#[test]
fn typed_pipe_to_self_rejects_a_poller_that_polls_on_every_wake() {
  let json = include_str!("typed_pipe_to_self_polls_on_every_wake_traces.json");
  let divergence = replay(json).expect_err("polls_on_every_wake mutant must diverge from the poller");
  assert_eq!(divergence.2, "wakeTwice");
  assert_eq!((divergence.3.polls, divergence.4.polls), (3, 2));
}

#[test]
fn typed_pipe_to_self_rejects_a_poller_that_keeps_the_future_when_a_scheduled_run_is_dropped() {
  let json = include_str!("typed_pipe_to_self_keeps_the_future_when_a_scheduled_run_is_dropped_traces.json");
  let divergence =
    replay(json).expect_err("keeps_the_future_when_a_scheduled_run_is_dropped mutant must diverge from the poller");
  assert_eq!(divergence.2, "dropScheduledRun");
  assert_eq!((divergence.3.live, divergence.4.live), (1, 0));
}

/// Whether the function had run when `pipe_to_self` returned.
#[test]
fn a_ready_result_is_not_adapted_inside_pipe_to_self() {
  let mut spec = FraktorSpec::new("TypedPipeToSelfReady");
  let mapped = Arc::new(AtomicUsize::new(0));
  let mapped_when_piped = Arc::new(Mutex::new(None));
  let (counter, seen) = (Arc::clone(&mapped), Arc::clone(&mapped_when_piped));
  let behavior = Behaviors::setup(move |context: &mut dyn ActorContext<&'static str>| {
    let counter_in_map = Arc::clone(&counter);
    context.pipe_to_self(ready(Ok::<_, ()>("ok")), move |result| {
      counter_in_map.fetch_add(1, Ordering::SeqCst);
      result.unwrap_or("ko")
    });
    *seen.lock().unwrap() = Some(counter.load(Ordering::SeqCst));
    Behaviors::receive_message(|_| Behaviors::same())
  });
  spec.system_mut().spawn_anonymous(behavior, &Props::empty());
  spec.system_mut().run_until_idle();
  assert_eq!(*mapped_when_piped.lock().unwrap(), Some(0), "the function ran inside pipe_to_self");
  assert_eq!(mapped.load(Ordering::SeqCst), 1);
  spec.terminate();
}
