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

//! Replay the mutable behavior contract against actors on both execution hosts.
//! After each non-terminal command a separate read must acquire the same state.
//! A lifecycle callback reports the final state before an instance is discarded.

use std::{
  cell::Cell,
  io, panic,
  sync::{
    atomic::{AtomicU32, Ordering},
    Arc,
  },
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, ReentrantBehaviorBorrowError, Signal, SupervisorStrategy},
  context::WrongActorContextError,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, TestError};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Recorder, Walks, SEED};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/typed_stateful_behavior_contract.qnt";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "tag")]
enum Phase {
  #[default]
  Unspawned,
  Running,
  Stopped,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "tag")]
enum Strategy {
  #[default]
  Unsupervised,
  Resume,
  Restart,
  Stop,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  phase: Phase,
  strategy: Strategy,
  #[serde(rename = "gen")]
  generation: u32,
  count: u32,
  borrowed: bool,
  reentrant_rejected: u32,
  pre_restarts: u32,
  post_stops: u32,
  last_signal_count: u32,
  bare_supervise_rejected: bool,
  foreign_rejected: bool,
}

#[derive(Clone, Copy, Debug)]
enum Host {
  Driven,
  Threads,
}

impl Host {
  fn setup(self) -> ActorSystemSetup {
    let setup = ActorSystemSetup::empty();
    match self {
      | Self::Driven => setup,
      | Self::Threads => {
        let threads = ChannelBoundary::new().default_dispatcher_executor_factory().expect("thread executor");
        let dispatchers =
          Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5));
        setup.with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers)
      },
    }
  }
}

#[derive(Clone, Copy)]
enum Command {
  Share,
  Read,
  Increment,
  Decline,
  Replace,
  Reenter,
  Fail(bool),
  Stop,
}

#[derive(Debug)]
enum Event {
  Instance(Behavior<Command>),
  Reading(u32, u32),
  Rejected,
  PreRestart(u32),
  PostStop(u32, u32),
}

fn counter(starts: Arc<AtomicU32>, events: ActorRef<Event>) -> Behavior<Command> {
  let generation = starts.fetch_add(1, Ordering::Relaxed) + 1;
  let signals = events.clone();
  Behaviors::try_receive_mut_with_signal(
    Cell::new(0),
    move |count, ctx, command| {
      match command {
        | Command::Share => {
          // The interpreter starts setup after the owner's mutable borrow ends.
          // A second dispatcher thread can use the instance as soon as it arrives.
          let events = events.clone();
          return Ok(Behaviors::setup(move |ctx| {
            events.tell(Event::Instance(ctx.current_behavior()));
            Behaviors::same()
          }));
        },
        | Command::Read => events.tell(Event::Reading(generation, count.get())),
        | Command::Increment => count.set(count.get() + 1),
        | Command::Decline => {
          count.set(count.get() + 1);
          return Ok(Behaviors::unhandled());
        },
        | Command::Replace => return Ok(counter(starts.clone(), events.clone())),
        | Command::Reenter => {
          let nested = ctx.current_behavior().interpret_message(ctx, Command::Increment);
          if nested.is_err_and(|cause| cause.is::<ReentrantBehaviorBorrowError>()) {
            events.tell(Event::Rejected);
          }
        },
        | Command::Fail(unwind) => {
          count.set(count.get() + 1);
          return match unwind {
            | true => panic!("failure after mutation"),
            | false => Err(TestError::new("failure after mutation").into()),
          };
        },
        | Command::Stop => return Ok(Behaviors::stopped()),
      }
      Ok(Behaviors::same())
    },
    move |count, _, signal| {
      match signal {
        | Signal::PreRestart => signals.tell(Event::PreRestart(count.get())),
        | Signal::PostStop => signals.tell(Event::PostStop(generation, count.get())),
        | _ => return Ok(Behaviors::unhandled()),
      }
      Ok(Behaviors::same())
    },
  )
}

struct Actor {
  kit: ActorTestKit,
  events: TestProbe<Event>,
  target: ActorRef<Command>,
}

impl Actor {
  fn spawn(host: Host, strategy: Strategy, unwind: bool) -> Self {
    let kit = ActorTestKit::with_setup("StatefulBehaviorReplay", host.setup());
    let events = kit.create_test_probe();
    let reply = events.actor_ref().clone();
    let starts = Arc::new(AtomicU32::new(0));
    let factory = Behaviors::setup(move |_| counter(starts.clone(), reply.clone()));
    let supervisor = match strategy {
      | Strategy::Unsupervised => None,
      | Strategy::Resume => Some(SupervisorStrategy::resume()),
      | Strategy::Restart => Some(SupervisorStrategy::restart().into()),
      | Strategy::Stop => Some(SupervisorStrategy::stop()),
    };
    // Match the injected failure only. Nested dispatch must return the typed
    // borrow error to the outer handler under each supervision strategy.
    let behavior = match supervisor {
      | None => factory,
      | Some(strategy) if unwind => factory.on_failure::<&'static str>(strategy),
      | Some(strategy) => factory.on_failure::<TestError>(strategy),
    };
    let target = kit.spawn(behavior);
    Self { kit, events, target }
  }

  fn share(&self) -> bool {
    self.target.tell(Command::Share);
    let Event::Instance(shared) = self.events.receive_message() else {
      panic!("the owner must provide its current behavior");
    };
    let result = self.kit.create_test_probe::<bool>();
    let reply = result.actor_ref().clone();
    // Interpret the actual instance with a second actor's context to inspect the
    // typed failure directly, before the adapter converts it to a log event.
    let other = self.kit.spawn(Behaviors::receive(move |ctx, _: Command| {
      let message = shared.interpret_message(ctx, Command::Increment);
      let signal = shared.interpret_signal(ctx, &Signal::PostStop);
      reply.tell(
        message.is_err_and(|e| e.is::<WrongActorContextError>())
          && signal.is_err_and(|e| e.is::<WrongActorContextError>()),
      );
      Behaviors::stopped()
    }));
    other.tell(Command::Increment);
    result.receive_message()
  }

  fn observe(&self, state: &mut Observed, stopping: bool) {
    state.borrowed = true;
    if stopping {
      self.kit.create_test_probe::<()>().expect_terminated(&self.target);
    } else {
      self.target.tell(Command::Read);
    }
    loop {
      match self.events.receive_message() {
        | Event::PreRestart(count) => {
          state.pre_restarts += 1;
          state.last_signal_count = count;
        },
        | Event::Instance(_) => panic!("unexpected shared instance while observing state"),
        | Event::Rejected => state.reentrant_rejected += 1,
        | Event::Reading(generation, count) => {
          state.generation = generation;
          state.count = count;
          state.phase = Phase::Running;
          state.borrowed = false;
          break;
        },
        | Event::PostStop(generation, count) => {
          state.generation = generation;
          state.count = count;
          state.phase = Phase::Stopped;
          state.last_signal_count = count;
          state.post_stops += 1;
          state.borrowed = false;
          break;
        },
      }
    }
  }
}

struct MutableDriver {
  host: Host,
  unwind: bool,
  actor: Option<Actor>,
  state: Observed,
}

impl MutableDriver {
  fn spawn(&mut self, strategy: Strategy) {
    self.state.strategy = strategy;
    let actor = Actor::spawn(self.host, strategy, self.unwind);
    actor.observe(&mut self.state, false);
    self.actor = Some(actor);
  }

  fn deliver(&mut self, command: Command) {
    let actor = self.actor.as_ref().expect("spawned actor");
    let stopping = matches!(command, Command::Stop)
      || (matches!(command, Command::Fail(_))
        && matches!(self.state.strategy, Strategy::Stop | Strategy::Unsupervised));
    actor.target.tell(command);
    actor.observe(&mut self.state, stopping);
  }
}

impl ReplayDriver for MutableDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => {
        self.actor = None;
        self.state = Observed::default();
      },
      | "SpawnUnsupervised" => self.spawn(Strategy::Unsupervised),
      | "SpawnResume" => self.spawn(Strategy::Resume),
      | "SpawnRestart" => self.spawn(Strategy::Restart),
      | "SpawnStop" => self.spawn(Strategy::Stop),
      | "MutateSame" => self.deliver(Command::Increment),
      | "MutateUnhandled" => self.deliver(Command::Decline),
      | "TransitionNew" => self.deliver(Command::Replace),
      | "ShareAttempt" | "MutantAllowSharing" => {
        let actor = self.actor.as_ref().expect("spawned owner");
        self.state.foreign_rejected = actor.share();
        actor.observe(&mut self.state, false);
      },
      | "ReentrantAttempt" => self.deliver(Command::Reenter),
      | "StopSelf" | "MutantSkipPostStop" => self.deliver(Command::Stop),
      | "FailAfterMutate" | "MutantPoisonBorrow" | "MutantRestartKeepsState" | "MutantResumeResetsState" => {
        self.deliver(Command::Fail(self.unwind));
      },
      | "RejectBareSupervise" | "MutantAllowBareSupervise" => {
        self.state.bare_supervise_rejected = panic::catch_unwind(|| {
          let bare = Behaviors::receive_mut((), |_, _, ()| Behaviors::same());
          Behaviors::supervise(bare).on_failure_any(SupervisorStrategy::restart())
        })
        .is_err_and(|e| e.downcast_ref::<&str>().is_some_and(|msg| msg.contains("Behaviors::setup")));
      },
      | other => return Err(io::Error::other(format!("unknown command {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Observed> {
    Ok(self.state)
  }
}

impl Driver for MutableDriver {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<MutableDriver> for Observed {
  fn from_driver(driver: &MutableDriver) -> Result<Self> {
    driver.observe_state()
  }
}

fn replay(run: &str, host: Host, unwind: bool) -> Walks {
  let (recorder, walks) = Recorder::over(MutableDriver { host, unwind, actor: None, state: Observed::default() });
  let config = TestRunner {
    test_name: format!("typed_stateful_behavior_contract {run} {host:?} unwind={unwind}"),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: None,
      test: run.to_owned(),
      max_samples: Some(1),
      seed: SEED.to_owned(),
    },
  };
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder)
  } else {
    run_test(recorder, config)
  };
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_stateful_behavior_contract_matches_quint_spec() {
  for host in [Host::Driven, Host::Threads] {
    for (run, final_action) in [
      ("resumeRetainsStateAndClearsBorrowTest", "MutateSame"),
      ("restartDeliversPreRestartAndResetsStateTest", "FailAfterMutate"),
      ("stopDeliversPostStopWithMutatedStateTest", "FailAfterMutate"),
      ("unsupervisedFailureTest", "FailAfterMutate"),
      ("reentrantRejectsAndPreservesOuterBorrowTest", "StopSelf"),
      ("sharingPreservesOwnerTest", "ShareAttempt"),
      ("supervisedReentryTest", "ReentrantAttempt"),
      ("transitionAndUnhandledTest", "TransitionNew"),
      ("bareSuperviseRejectedTest", "RejectBareSupervise"),
    ] {
      for unwind in [false, true] {
        let walks = replay(run, host, unwind);
        assert!(walks.divergences.is_empty(), "{host:?} {run} diverged at {:?}", walks.divergences);
        assert!(walks.actions.contains(final_action), "{run} must exercise {final_action}");
      }
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_stateful_behavior_contract_rejects_each_mutant() {
  for host in [Host::Driven, Host::Threads] {
    for (action, fields) in [
      ("MutantPoisonBorrow", &["borrowed"][..]),
      ("MutantRestartKeepsState", &["count", "gen"]),
      ("MutantAllowSharing", &["count", "foreignRejected"]),
      ("MutantResumeResetsState", &["count"]),
      ("MutantAllowBareSupervise", &["bareSuperviseRejected"]),
      ("MutantSkipPostStop", &["postStops"]),
    ] {
      let run = format!("mutant{}Test", &action["Mutant".len()..]);
      let walks = replay(&run, host, false);
      let divergence = (action.to_owned(), fields.iter().map(|field| (*field).to_owned()).collect());
      assert_eq!(walks.divergences, [divergence].into(), "{host:?} {run} must diverge at {action} on {fields:?}");
    }
  }
}
