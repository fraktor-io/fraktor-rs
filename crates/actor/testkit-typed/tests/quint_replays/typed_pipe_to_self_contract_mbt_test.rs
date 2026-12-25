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

//! Replays `crates/actor/typed/specs/interface/typed_pipe_to_self_contract.qnt`
//! through `quint-connect` against `ActorContext::pipe_to_self` using public
//! API only (#2684).

use std::{
  collections::BTreeSet,
  future::{ready, Future},
  io,
  panic::panic_any,
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicI64, Ordering},
    Arc, Mutex, MutexGuard,
  },
  task::{Context, Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef as ClassicActorRef, dead_letter::DeadLetter, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  event::EventClass,
  executor::ShardBoundary,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::{ActorContext, PipedFailure},
  props::Props,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestException, TestKitSettings};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as QuintResult, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Divergence, Recorder, Walks, SEED};

const SPEC: &str = "../typed/specs/interface/typed_pipe_to_self_contract.qnt";
const SAMPLES: usize = 256;
const STEPS: usize = 7;
const SYSTEM: &str = "PipeToSelfContractReplay";
const PINNED_DISPATCHER: &str = "pipe-to-self-contract-dispatcher";

fn limit() -> Duration {
  TestKitSettings::new().dilated(Duration::from_secs(5))
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
struct Observed {
  status: String,
  #[serde(rename = "systemUp")]
  system_up: bool,
  starts: i64,
  handled: Vec<String>,
  signals: Vec<String>,
  #[serde(rename = "mapRuns")]
  map_runs: i64,
  #[serde(rename = "mapOffActorThread")]
  map_off_actor_thread: bool,
  #[serde(rename = "deadLettered")]
  dead_lettered: i64,
}

#[derive(Clone, Copy)]
enum Outcome {
  Ok,
  Ko,
  MapFails,
}

impl Outcome {
  fn result(self) -> Result<&'static str, TestException> {
    match self {
      | Self::Ok => Ok("ok"),
      | Self::Ko => Err(TestException::new("ko")),
      | Self::MapFails => Ok("map-fails"),
    }
  }
}

#[derive(Default)]
struct PendingSlot {
  outcome: Option<Outcome>,
  waker: Option<Waker>,
}

#[derive(Clone, Default)]
struct PendingSource(Arc<Mutex<PendingSlot>>);

impl PendingSource {
  fn has_waker(&self) -> bool {
    self.0.lock().expect("source lock").waker.is_some()
  }

  fn complete_from_outside_thread(&self, outcome: Outcome) {
    let source = self.clone();
    thread::Builder::new()
      .name("completing-thread".to_owned())
      .spawn(move || {
        let waker = {
          let mut slot = source.0.lock().expect("source lock");
          slot.outcome = Some(outcome);
          slot.waker.take()
        };
        if let Some(waker) = waker {
          waker.wake();
        }
      })
      .expect("completing thread spawns")
      .join()
      .expect("completing thread joins");
  }
}

struct PendingFuture(PendingSource);

impl Future for PendingFuture {
  type Output = Result<&'static str, TestException>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let mut slot = self.0 .0.lock().expect("source lock");
    if let Some(outcome) = slot.outcome.take() {
      return Poll::Ready(outcome.result());
    }
    let previous = slot.waker.replace(context.waker().clone());
    drop(slot);
    drop(previous);
    Poll::Pending
  }
}

enum Cmd {
  PipeReadyOk,
  PipeReadyKo,
  PipeReadyMapFails,
  PipePending(PendingSource),
  Mapped(&'static str),
  After,
  Stop,
}

struct Shared {
  observed: Mutex<Observed>,
  stopped: AtomicBool,
  dead_letters: AtomicI64,
}

impl Shared {
  fn new() -> Self {
    Self {
      observed: Mutex::new(Observed {
        status: "running".to_owned(),
        system_up: true,
        starts: 0,
        handled: Vec::new(),
        signals: Vec::new(),
        map_runs: 0,
        map_off_actor_thread: false,
        dead_lettered: 0,
      }),
      stopped: AtomicBool::new(false),
      dead_letters: AtomicI64::new(0),
    }
  }

  fn lock(&self) -> MutexGuard<'_, Observed> {
    self.observed.lock().expect("observed lock")
  }
}

fn map_result(
  shared: Arc<Shared>,
) -> impl FnOnce(Result<&'static str, PipedFailure<TestException>>) -> Cmd + Send + 'static {
  let expected_prefix = format!("{SYSTEM}-{PINNED_DISPATCHER}-");
  move |result| {
    let current = thread::current().name().unwrap_or_default().to_owned();
    {
      let mut obs = shared.lock();
      obs.map_runs += 1;
      if !current.starts_with(&expected_prefix) {
        obs.map_off_actor_thread = true;
      }
    }
    match result {
      | Ok("map-fails") => panic_any(TestException::new("map fails")),
      | Ok(label) => Cmd::Mapped(label),
      | Err(_) => Cmd::Mapped("ko"),
    }
  }
}

fn actor_behavior(shared: Arc<Shared>) -> Behavior<Cmd> {
  Behaviors::setup(move |_ctx| {
    shared.lock().starts += 1;
    let on_msg = Arc::clone(&shared);
    let on_sig = Arc::clone(&shared);
    Behaviors::receive_with_signal(
      move |ctx: &mut dyn ActorContext<Cmd>, cmd: Cmd| match cmd {
        | Cmd::PipeReadyOk => {
          ctx.pipe_to_self(ready(Outcome::Ok.result()), map_result(Arc::clone(&on_msg)));
          ctx.self_ref().tell(Cmd::After);
          Behaviors::same()
        },
        | Cmd::PipeReadyKo => {
          ctx.pipe_to_self(ready(Outcome::Ko.result()), map_result(Arc::clone(&on_msg)));
          Behaviors::same()
        },
        | Cmd::PipeReadyMapFails => {
          ctx.pipe_to_self(ready(Outcome::MapFails.result()), map_result(Arc::clone(&on_msg)));
          Behaviors::same()
        },
        | Cmd::PipePending(source) => {
          ctx.pipe_to_self(PendingFuture(source), map_result(Arc::clone(&on_msg)));
          Behaviors::same()
        },
        | Cmd::Mapped(label) => {
          on_msg.lock().handled.push(label.to_owned());
          Behaviors::same()
        },
        | Cmd::After => {
          on_msg.lock().handled.push("after".to_owned());
          Behaviors::same()
        },
        | Cmd::Stop => Behaviors::stopped(),
      },
      move |_ctx, signal| match signal {
        | Signal::PreRestart => {
          on_sig.lock().signals.push("PreRestart".to_owned());
          Behaviors::same()
        },
        | Signal::PostStop => {
          on_sig.stopped.store(true, Ordering::SeqCst);
          Behaviors::same()
        },
        | _ => Behaviors::unhandled(),
      },
    )
  })
  .on_failure::<TestException>(SupervisorStrategy::restart())
}

fn wait_until(mut cond: impl FnMut() -> bool, what: &str) {
  let deadline = Instant::now() + limit();
  while !cond() {
    assert!(Instant::now() < deadline, "timed out waiting for {what}");
    thread::yield_now();
  }
}

struct Run {
  kit: Option<ActorTestKit>,
  actor: ActorRef<Cmd>,
  shared: Arc<Shared>,
  pending: Option<PendingSource>,
}

impl Run {
  fn start(outside: &ActorTestKit) -> Self {
    let threads = || ChannelBoundary::new().default_dispatcher_executor_factory().expect("boundary has threads");
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, threads(), Throughput::new(5))
      .with_pinned(PINNED_DISPATCHER, threads());
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    let kit = ActorTestKit::with_setup(SYSTEM, setup);
    let shared = Arc::new(Shared::new());

    let dl_shared = Arc::clone(&shared);
    let listener = outside.system().classic().downgrade().function_ref(
      "contract-dead-letters",
      move |_: Option<&ClassicActorRef>, msg| {
        if let Some(dead) = msg.downcast_ref::<DeadLetter>() {
          if dead.message().payload_type_name().contains("AdaptMessage") {
            dl_shared.dead_letters.fetch_add(1, Ordering::SeqCst);
          }
        }
      },
    );
    assert!(kit.system().classic().event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));

    let actor = kit.spawn_with_props(
      actor_behavior(Arc::clone(&shared)),
      Props::empty().with_dispatcher_from_config(PINNED_DISPATCHER),
    );
    wait_until(|| shared.lock().starts == 1, "actor start");
    Self { kit: Some(kit), actor, shared, pending: None }
  }

  fn snapshot(&self) -> Observed {
    let mut obs = self.shared.lock().clone();
    obs.dead_lettered = self.shared.dead_letters.load(Ordering::SeqCst);
    obs
  }

  fn complete(&mut self, outcome: Outcome) -> QuintResult {
    let source = self.pending.take().ok_or_else(|| io::Error::other("no pending future"))?;
    let expected_handled = self.shared.lock().handled.len();
    let expected_starts = self.shared.lock().starts;
    let expected_dl = self.shared.dead_letters.load(Ordering::SeqCst);
    let active = self.shared.lock().system_up && self.shared.lock().status == "running";

    source.complete_from_outside_thread(outcome);
    if active {
      match outcome {
        | Outcome::MapFails => {
          wait_until(|| self.shared.lock().starts == expected_starts + 1, "supervisor restart");
        },
        | Outcome::Ok | Outcome::Ko => {
          wait_until(|| self.shared.lock().handled.len() == expected_handled + 1, "completed message");
        },
      }
    } else {
      wait_until(|| self.shared.dead_letters.load(Ordering::SeqCst) == expected_dl + 1, "dead letter");
    }
    Ok(())
  }
}

struct ContractDriver {
  outside: ActorTestKit,
  run: Option<Run>,
}

impl ContractDriver {
  fn new() -> Self {
    Self { outside: ActorTestKit::new("PipeToSelfContractObserver"), run: None }
  }
}

impl ReplayDriver for ContractDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if action.starts_with("init") {
      self.run = Some(Run::start(&self.outside));
      return Ok(());
    }
    let run = self.run.as_mut().ok_or_else(|| io::Error::other("walk must start with init"))?;
    match action {
      | "pipeReadyOk" => {
        let before = run.shared.lock().handled.len();
        run.actor.tell(Cmd::PipeReadyOk);
        wait_until(|| run.shared.lock().handled.len() == before + 2, "ready ok + after");
      },
      | "pipeReadyKo" => {
        let before = run.shared.lock().handled.len();
        run.actor.tell(Cmd::PipeReadyKo);
        wait_until(|| run.shared.lock().handled.len() == before + 1, "ready ko");
      },
      | "pipeReadyMapFails" => {
        let before = run.shared.lock().starts;
        run.actor.tell(Cmd::PipeReadyMapFails);
        wait_until(|| run.shared.lock().starts == before + 1, "ready map failure restart");
      },
      | "pipePending" => {
        let source = PendingSource::default();
        run.actor.tell(Cmd::PipePending(source.clone()));
        wait_until(|| source.has_waker(), "first poll registered waker");
        run.pending = Some(source);
      },
      | "completeOk" => run.complete(Outcome::Ok)?,
      | "completeKo" => run.complete(Outcome::Ko)?,
      | "completeMapFails" => run.complete(Outcome::MapFails)?,
      | "stopActor" => {
        run.actor.tell(Cmd::Stop);
        wait_until(|| run.shared.stopped.load(Ordering::SeqCst), "actor stop");
        run.shared.lock().status = "stopped".to_owned();
      },
      | "stopSystem" => {
        if let Some(mut kit) = run.kit.take() {
          kit.shutdown_test_kit();
        }
        let mut obs = run.shared.lock();
        obs.system_up = false;
        obs.status = "stopped".to_owned();
      },
      | other => return Err(io::Error::other(format!("unknown action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ContractDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<ContractDriver> for Observed {
  fn from_driver(driver: &ContractDriver) -> QuintResult<Self> {
    let run = driver.run.as_ref().ok_or_else(|| io::Error::other("walk must start with init"))?;
    Ok(run.snapshot())
  }
}

fn replay(init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(ContractDriver::new());
  let outcome = {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(
        env!("CARGO_MANIFEST_DIR"),
        &(Config {
          test_name: format!("typed_pipe_to_self_contract {init}"),
          gen_config: RunConfig {
            spec: SPEC.to_string(),
            main: None,
            init: Some(init.to_owned()),
            step: None,
            max_samples: Some(SAMPLES),
            max_steps: Some(STEPS),
            seed: SEED.to_owned(),
          },
        }),
        recorder,
      )
    } else {
      run_test(
        recorder,
        Config {
          test_name: format!("typed_pipe_to_self_contract {init}"),
          gen_config: RunConfig {
            spec: SPEC.to_string(),
            main: None,
            init: Some(init.to_owned()),
            step: None,
            max_samples: Some(SAMPLES),
            max_steps: Some(STEPS),
            seed: SEED.to_owned(),
          },
        },
      )
    }
  };
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_pipe_to_self_contract_matches_quint_spec() {
  let walks = replay("init");
  assert!(walks.divergences.is_empty(), "pipe_to_self contract diverged at {:?}", walks.divergences);
  let expected = [
    "completeKo",
    "completeMapFails",
    "completeOk",
    "init",
    "pipePending",
    "pipeReadyKo",
    "pipeReadyMapFails",
    "pipeReadyOk",
    "stopActor",
    "stopSystem",
  ];
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "walks must cover every contract action");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_pipe_to_self_contract_rejects_each_mutant() {
  type Way = (&'static str, &'static [&'static str]);
  let expected: [(&str, &[Way]); 5] = [
    (
      "initMapsOutsideActor",
      &[
        ("completeKo", &["mapOffActorThread"]),
        ("completeMapFails", &["mapOffActorThread"]),
        ("completeOk", &["mapOffActorThread"]),
      ],
    ),
    (
      "initMapFailureSkipsSupervision",
      &[("completeMapFails", &["signals", "starts"]), ("pipeReadyMapFails", &["signals", "starts"])],
    ),
    (
      "initDeliversAfterStop",
      &[
        ("completeKo", &["deadLettered", "handled", "mapRuns"]),
        ("completeMapFails", &["deadLettered", "mapRuns", "signals", "starts"]),
        ("completeOk", &["deadLettered", "handled", "mapRuns"]),
      ],
    ),
    (
      "initDropsOnSystemStop",
      &[("completeKo", &["deadLettered"]), ("completeMapFails", &["deadLettered"]), ("completeOk", &["deadLettered"])],
    ),
    ("initReadyAfterSelfTell", &[("pipeReadyOk", &["handled"])]),
  ];
  for (mutant, ways) in expected {
    let found = replay(mutant).divergences;
    let all: BTreeSet<Divergence> = ways
      .iter()
      .map(|(action, fields)| ((*action).to_owned(), fields.iter().map(|field| (*field).to_owned()).collect()))
      .collect();
    assert_eq!(found, all, "`{mutant}` must diverge everywhere its broken rule shows, and nowhere else");
  }
}

/// A future that completes 15 ms before the system terminates is either adapted
/// or dead-lettered, and never lost (#2738).
#[test]
fn typed_pipe_to_self_contract_handles_15ms_wake_before_system_stop() {
  let outside = ActorTestKit::new("PipeToSelfRaceObserver");
  for _ in 0..5 {
    let mut run = Run::start(&outside);
    let source = PendingSource::default();
    run.actor.tell(Cmd::PipePending(source.clone()));
    wait_until(|| source.has_waker(), "first poll registered waker");
    source.complete_from_outside_thread(Outcome::Ok);
    thread::sleep(TestKitSettings::new().dilated(Duration::from_millis(15)));
    if let Some(mut kit) = run.kit.take() {
      kit.shutdown_test_kit();
    }
    wait_until(
      || {
        let obs = run.snapshot();
        obs.handled.len() + usize::try_from(obs.dead_lettered).unwrap_or(0) == 1
      },
      "result either handled or dead-lettered",
    );
    let obs = run.snapshot();
    assert!(!obs.map_off_actor_thread, "map_result ran off actor thread");
    assert_eq!(obs.map_runs + obs.dead_lettered, 1, "completion must be accounted for exactly once");
  }
}
