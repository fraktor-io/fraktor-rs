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

//! Replays `actor_adapter_supervision_contract.qnt` against a real typed parent
//! supervising typed and classic children without `SupervisionRegistry`.
//!
//! The walks run twice: `Host::Driven` runs the system on the test's thread until
//! it is idle, and `Host::Threads` leaves the actors to the threads of a
//! dispatcher.

use std::{
  collections::BTreeSet,
  io,
  result::Result as StdResult,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    setup::ActorSystemSetup,
    supervision::{ActorError, FailureCause},
    Actor as ClassicActor, ActorContext as ClassicActorContext, Props as ClassicProps,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  executor::ShardBoundary,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorContextOps,
  behavior::{Behaviors, Signal},
  context::ActorContext,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestError, TestKitSettings};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::assertion_error::AssertionErrorSource;
use crate::walks::{Recorder, Walks, SAMPLES, SEED};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/actor_adapter_supervision_contract.qnt";
const STEPS: usize = 6;
const WAIT: Duration = Duration::from_secs(2);

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
struct Observed {
  #[serde(rename = "childAlive")]
  child_alive: bool,
  restarts: i64,
  heard: Vec<String>,
}

enum ParentCmd {
  Watch,
  Unwatch,
  FailChild,
  FailChildWithError,
  StopChild,
  Sync(Sender<()>),
}

enum TypedChildCmd {
  Fail,
  Stop,
}

#[derive(Clone, Copy)]
enum ClassicChildCmd {
  Fail,
  /// Fail with a cause that is not an `Exception`.
  FailWithError,
  Stop,
}

/// What runs the actors of a walk.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Host {
  /// The thread of the test, until nothing is left to run.
  #[default]
  Driven,
  /// The threads of the default dispatcher.
  Threads,
}

impl Host {
  fn setup(self) -> ActorSystemSetup {
    let setup = ActorSystemSetup::empty();
    if self == Self::Driven {
      return setup;
    }
    let threads = ChannelBoundary::new().default_dispatcher_executor_factory().expect("the boundary has threads");
    let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5));
    setup.with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers)
  }
}

struct ClassicWorker {
  restarts: Arc<AtomicUsize>,
  alive: Arc<AtomicUsize>,
  answered: Sender<()>,
}

impl ClassicActor for ClassicWorker {
  fn pre_start(&mut self, _context: &mut ClassicActorContext<'_>) -> StdResult<(), ActorError> {
    self.alive.store(1, Ordering::Release);
    Ok(())
  }

  fn post_restart(
    &mut self,
    _context: &mut ClassicActorContext<'_>,
    _reason: &FailureCause,
  ) -> StdResult<(), ActorError> {
    self.restarts.fetch_add(1, Ordering::AcqRel);
    self.alive.store(1, Ordering::Release);
    self.answered.send(()).unwrap_or_default();
    Ok(())
  }

  fn post_stop(&mut self) -> StdResult<(), ActorError> {
    self.alive.store(0, Ordering::Release);
    Ok(())
  }

  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> StdResult<(), ActorError> {
    match message.downcast_ref::<ClassicChildCmd>().copied() {
      | Some(ClassicChildCmd::Fail) => Err(ActorError::custom(TestError::new("classic child boom"))),
      | Some(ClassicChildCmd::FailWithError) => {
        context.actor_of(AssertionErrorSource::props(), "source")?;
        Ok(())
      },
      | Some(ClassicChildCmd::Stop) => {
        context.stop(&context.self_ref());
        Ok(())
      },
      | None => Ok(()),
    }
  }
}

enum ChildHandle {
  Typed(ActorRef<TypedChildCmd>),
  Classic(ClassicActorRef),
}

impl ChildHandle {
  fn classic(&self) -> ClassicActorRef {
    match self {
      | Self::Typed(child) => child.classic_ref().expect("a local actor"),
      | Self::Classic(child) => child.clone(),
    }
  }
}

struct Rig {
  host: Host,
  /// Gets a message when the child has restarted or terminated.
  answered: Receiver<()>,
  kit: ActorTestKit,
  parent: ActorRef<ParentCmd>,
  restarts: Arc<AtomicUsize>,
  alive: Arc<AtomicUsize>,
  heard: Arc<Mutex<Vec<String>>>,
}

impl Rig {
  fn new(host: Host, kind: &str) -> Self {
    let kit = ActorTestKit::with_setup("ActorAdapterSupervisionMbt", host.setup());
    let (answer, answered) = channel();
    let (started, starting) = channel();
    let restarted = answer.clone();
    let restarts = Arc::new(AtomicUsize::new(0));
    let alive = Arc::new(AtomicUsize::new(1));
    let heard = Arc::new(Mutex::new(Vec::new()));
    let is_typed = kind == "typed";

    let parent_restarts = Arc::clone(&restarts);
    let parent_alive = Arc::clone(&alive);
    let parent_heard = Arc::clone(&heard);

    let parent = kit.spawn(Behaviors::setup(move |ctx| {
      let child = if is_typed {
        let alive_flag = Arc::clone(&parent_alive);
        let child_ref = ctx.spawn_anonymous(Behaviors::receive_with_signal(
          |_ctx, msg: TypedChildCmd| match msg {
            | TypedChildCmd::Fail => panic!("{}", TestError::new("typed child boom")),
            | TypedChildCmd::Stop => Behaviors::stopped(),
          },
          move |_ctx, signal| {
            if *signal == Signal::PostStop {
              alive_flag.store(0, Ordering::Release);
            }
            Behaviors::same()
          },
        ));
        ChildHandle::Typed(child_ref)
      } else {
        let restarts_flag = Arc::clone(&parent_restarts);
        let alive_flag = Arc::clone(&parent_alive);
        let restarted = restarted.clone();
        let props = ClassicProps::new(move || ClassicWorker {
          restarts: Arc::clone(&restarts_flag),
          alive: Arc::clone(&alive_flag),
          answered: restarted.clone(),
        });
        let classic_ref = ctx.actor_of(props).expect("kernel actor context supports classic children");
        ChildHandle::Classic(classic_ref)
      };

      started.send(child.classic()).expect("the rig waits for the child");
      let heard_sig = Arc::clone(&parent_heard);
      Behaviors::receive_with_signal(
        move |ctx: &mut dyn ActorContext<ParentCmd>, cmd: ParentCmd| {
          match cmd {
            | ParentCmd::Watch => match &child {
              | ChildHandle::Typed(r) => ctx.watch(r),
              | ChildHandle::Classic(r) => {
                let target = r.clone();
                ctx.to_classic(|classic| {
                  classic.watch(&target).expect("a first watch is accepted");
                });
              },
            },
            | ParentCmd::Unwatch => match &child {
              | ChildHandle::Typed(r) => ctx.unwatch(r),
              | ChildHandle::Classic(r) => {
                let target = r.clone();
                ctx.to_classic(|classic| {
                  classic.unwatch(&target);
                });
              },
            },
            | ParentCmd::FailChild => match &child {
              | ChildHandle::Typed(r) => r.tell(TypedChildCmd::Fail),
              | ChildHandle::Classic(r) => r.tell(Message::new(ClassicChildCmd::Fail), r.no_sender()),
            },
            | ParentCmd::FailChildWithError => match &child {
              | ChildHandle::Typed(_) => panic!("only a classic child fails with an error"),
              | ChildHandle::Classic(r) => r.tell(Message::new(ClassicChildCmd::FailWithError), r.no_sender()),
            },
            | ParentCmd::StopChild => match &child {
              | ChildHandle::Typed(r) => r.tell(TypedChildCmd::Stop),
              | ChildHandle::Classic(r) => r.tell(Message::new(ClassicChildCmd::Stop), r.no_sender()),
            },
            | ParentCmd::Sync(reply) => reply.send(()).unwrap_or_default(),
          }
          Behaviors::same()
        },
        move |_ctx, signal| {
          match signal {
            | Signal::ChildFailed(_) => heard_sig.lock().unwrap().push(String::from("ChildFailed")),
            | Signal::Terminated(_) => heard_sig.lock().unwrap().push(String::from("Terminated")),
            | _ => {},
          }
          Behaviors::same()
        },
      )
    }));

    if host == Host::Driven {
      kit.system().classic().downgrade().run_until_idle();
    }
    let child = starting.recv_timeout(dilated(WAIT)).expect("the parent starts its child");
    let (watching, watched) = channel();
    kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
      let target = child.clone();
      ctx.to_classic(|classic| {
        classic.watch(&target).expect("a first watch is accepted");
      });
      watching.send(()).expect("the rig waits for the watcher");
      let answer = answer.clone();
      Behaviors::receive_with_signal(
        |_ctx, ()| Behaviors::same(),
        move |_ctx, signal| {
          if signal.terminated().is_some() {
            answer.send(()).unwrap_or_default();
          }
          Behaviors::same()
        },
      )
    }));
    if host == Host::Driven {
      kit.system().classic().downgrade().run_until_idle();
    }
    watched.recv_timeout(dilated(WAIT)).expect("the watcher watches the child");

    let mut rig = Self { host, answered, kit, parent, restarts, alive, heard };
    rig.settle();
    rig
  }

  fn send(&mut self, cmd: ParentCmd) {
    let child_answers = !matches!(cmd, ParentCmd::Watch | ParentCmd::Unwatch);
    self.parent.tell(cmd);
    if self.host == Host::Driven {
      self.kit.system_mut().run_until_idle();
    }
    if child_answers {
      self.answered.recv_timeout(dilated(WAIT)).expect("the child restarts or terminates");
    }
    self.settle();
  }

  /// Waits until the parent has handled what it was sent. The notice of the
  /// child's end reaches the parent before the watcher, but as a system message
  /// that tells the parent its `Terminated`, which may be behind the first
  /// `Sync`. It is before the second one.
  fn settle(&mut self) {
    let (reply, replied) = channel();
    for _ in 0..2 {
      self.parent.tell(ParentCmd::Sync(reply.clone()));
      if self.host == Host::Driven {
        self.kit.system_mut().run_until_idle();
      }
      replied.recv_timeout(dilated(WAIT)).expect("the parent handles its messages");
    }
  }

  fn snapshot(&self) -> Observed {
    Observed {
      child_alive: self.alive.load(Ordering::Acquire) != 0,
      restarts: i64::try_from(self.restarts.load(Ordering::Acquire)).expect("restarts fit in i64"),
      heard: self.heard.lock().unwrap().clone(),
    }
  }
}

impl Drop for Rig {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

#[derive(Default)]
struct SupervisionDriver {
  host: Host,
  rig: Option<Rig>,
}

impl State<SupervisionDriver> for Observed {
  fn from_driver(driver: &SupervisionDriver) -> Result<Self> {
    let rig = driver.rig.as_ref().ok_or_else(|| io::Error::other("driver not initialized"))?;
    Ok(rig.snapshot())
  }
}

impl ReplayDriver for SupervisionDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "initTyped" | "initIgnoresWatch" | "initRestartsTyped" => {
        self.rig = None;
        self.rig = Some(Rig::new(self.host, "typed"));
      },
      | "initClassic" | "initStopsClassic" | "initEscalatesError" => {
        self.rig = None;
        self.rig = Some(Rig::new(self.host, "classic"));
      },
      | "watch" => self.rig.as_mut().expect("initialized").send(ParentCmd::Watch),
      | "unwatch" => self.rig.as_mut().expect("initialized").send(ParentCmd::Unwatch),
      | "failChild" => self.rig.as_mut().expect("initialized").send(ParentCmd::FailChild),
      | "failChildWithError" => self.rig.as_mut().expect("initialized").send(ParentCmd::FailChildWithError),
      | "stopChild" => self.rig.as_mut().expect("initialized").send(ParentCmd::StopChild),
      | "idle" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SupervisionDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn dilated(duration: Duration) -> Duration {
  TestKitSettings::new().dilated(duration)
}

fn replay(host: Host, init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(SupervisionDriver { host, rig: None });
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(
      env!("CARGO_MANIFEST_DIR"),
      &(Config {
        test_name: format!("actor_adapter_supervision {init} {host:?}"),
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
        test_name: format!("actor_adapter_supervision {init} {host:?}"),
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
  };
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_adapter_supervision_matches_quint_spec() {
  matches_quint_spec(Host::Driven);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_adapter_supervision_matches_quint_spec_on_threads() {
  matches_quint_spec(Host::Threads);
}

fn matches_quint_spec(host: Host) {
  for init in ["initTyped", "initClassic"] {
    let walks = replay(host, init);
    assert!(walks.divergences.is_empty(), "`{init}`: parent diverged at {:?}", walks.divergences);
    let mut expected = BTreeSet::from([init, "watch", "unwatch", "failChild", "stopChild", "idle"].map(str::to_owned));
    if init == "initClassic" {
      expected.insert(String::from("failChildWithError"));
    }
    assert_eq!(walks.actions, expected, "`{init}`: walks must cover every action");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_adapter_supervision_rejects_each_mutant() {
  let ignores_watch = replay(Host::Driven, "initIgnoresWatch");
  assert_eq!(
    ignores_watch.divergences,
    BTreeSet::from([(String::from("failChild"), vec![String::from("heard")])]),
    "`initIgnoresWatch` must diverge on failChild.heard when unwatched",
  );

  rejects_restarts_typed(Host::Driven);

  let stops_classic = replay(Host::Driven, "initStopsClassic");
  assert_eq!(
    stops_classic.divergences,
    BTreeSet::from([
      (String::from("failChild"), vec![String::from("childAlive"), String::from("restarts")]),
      (String::from("failChild"), vec![String::from("childAlive"), String::from("heard"), String::from("restarts")],),
    ]),
    "`initStopsClassic` must diverge on failChild.childAlive/restarts (and heard when watched)",
  );

  rejects_escalates_error(Host::Driven);
}

/// One broken rule for each kind of child.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_adapter_supervision_rejects_mutants_on_threads() {
  rejects_restarts_typed(Host::Threads);
  rejects_escalates_error(Host::Threads);
}

fn rejects_restarts_typed(host: Host) {
  let restarts_typed = replay(host, "initRestartsTyped");
  assert_eq!(
    restarts_typed.divergences,
    BTreeSet::from([
      (String::from("failChild"), vec![String::from("childAlive"), String::from("restarts")]),
      (String::from("failChild"), vec![String::from("childAlive"), String::from("heard"), String::from("restarts")],),
    ]),
    "`initRestartsTyped` must diverge on failChild.childAlive/restarts (and heard when watched)",
  );
}

fn rejects_escalates_error(host: Host) {
  let escalates_error = replay(host, "initEscalatesError");
  assert_eq!(
    escalates_error.divergences,
    BTreeSet::from([(String::from("failChildWithError"), vec![String::from("childAlive"), String::from("restarts")])]),
    "`initEscalatesError` must diverge on failChildWithError.childAlive/restarts",
  );
}
