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

//! Replays `actor_adapter_supervision.qnt` against a real typed parent
//! supervising typed and classic children without `SupervisionRegistry`.

use std::{
  collections::BTreeSet,
  io,
  result::Result as StdResult,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    supervision::{ActorError, FailureCause},
    Actor as ClassicActor, ActorContext as ClassicActorContext, Props as ClassicProps,
  },
  message::Message,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorContextOps,
  behavior::{Behaviors, Signal},
  context::ActorContext,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestException};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::assertion_error::AssertionErrorSource;
use crate::walks::{Recorder, Walks, SAMPLES, SEED};

const SPEC: &str = "../typed/specs/interface/actor_adapter_supervision_contract.qnt";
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
  Sync(ActorRef<()>),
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

struct ClassicWorker {
  restarts: Arc<AtomicUsize>,
  alive: Arc<AtomicUsize>,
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
    Ok(())
  }

  fn post_stop(&mut self) -> StdResult<(), ActorError> {
    self.alive.store(0, Ordering::Release);
    Ok(())
  }

  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> StdResult<(), ActorError> {
    match message.downcast_ref::<ClassicChildCmd>().copied() {
      | Some(ClassicChildCmd::Fail) => Err(ActorError::custom(TestException::new("classic child boom"))),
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

struct Rig {
  kit: ActorTestKit,
  parent: ActorRef<ParentCmd>,
  restarts: Arc<AtomicUsize>,
  alive: Arc<AtomicUsize>,
  heard: Arc<Mutex<Vec<String>>>,
}

impl Rig {
  fn new(kind: &str) -> Self {
    let kit = ActorTestKit::new("ActorAdapterSupervisionMbt");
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
            | TypedChildCmd::Fail => panic!("{}", TestException::new("typed child boom")),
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
        let props = ClassicProps::new(move || ClassicWorker {
          restarts: Arc::clone(&restarts_flag),
          alive: Arc::clone(&alive_flag),
        });
        let classic_ref = ctx.actor_of(props).expect("kernel actor context supports classic children");
        ChildHandle::Classic(classic_ref)
      };

      let heard_sig = Arc::clone(&parent_heard);
      Behaviors::receive_with_signal(
        move |ctx: &mut dyn ActorContext<ParentCmd>, cmd: ParentCmd| {
          match cmd {
            | ParentCmd::Watch => match &child {
              | ChildHandle::Typed(r) => ctx.watch(r),
              | ChildHandle::Classic(r) => {
                let target = r.clone();
                ctx.to_classic(|classic| {
                  classic.watch(&target);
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
            | ParentCmd::Sync(reply) => reply.tell(()),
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

    let mut rig = Self { kit, parent, restarts, alive, heard };
    rig.settle();
    rig
  }

  fn send(&mut self, cmd: ParentCmd) {
    self.parent.tell(cmd);
    self.settle();
  }

  fn settle(&mut self) {
    self.kit.system_mut().run_until_idle();
    let probe = self.kit.create_test_probe::<()>();
    self.parent.tell(ParentCmd::Sync(probe.actor_ref().clone()));
    probe.expect_message_within(WAIT, ());
    self.kit.system_mut().run_until_idle();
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
        self.rig = Some(Rig::new("typed"));
      },
      | "initClassic" | "initStopsClassic" | "initEscalatesError" => {
        self.rig = None;
        self.rig = Some(Rig::new("classic"));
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

fn replay(init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(SupervisionDriver::default());
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(
      env!("CARGO_MANIFEST_DIR"),
      &(Config {
        test_name: format!("actor_adapter_supervision {init}"),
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
        test_name: format!("actor_adapter_supervision {init}"),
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
  for init in ["initTyped", "initClassic"] {
    let walks = replay(init);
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
  let ignores_watch = replay("initIgnoresWatch");
  assert_eq!(
    ignores_watch.divergences,
    BTreeSet::from([(String::from("failChild"), vec![String::from("heard")])]),
    "`initIgnoresWatch` must diverge on failChild.heard when unwatched",
  );

  let restarts_typed = replay("initRestartsTyped");
  assert_eq!(
    restarts_typed.divergences,
    BTreeSet::from([
      (String::from("failChild"), vec![String::from("childAlive"), String::from("restarts")]),
      (String::from("failChild"), vec![String::from("childAlive"), String::from("heard"), String::from("restarts")],),
    ]),
    "`initRestartsTyped` must diverge on failChild.childAlive/restarts (and heard when watched)",
  );

  let stops_classic = replay("initStopsClassic");
  assert_eq!(
    stops_classic.divergences,
    BTreeSet::from([
      (String::from("failChild"), vec![String::from("childAlive"), String::from("restarts")]),
      (String::from("failChild"), vec![String::from("childAlive"), String::from("heard"), String::from("restarts")],),
    ]),
    "`initStopsClassic` must diverge on failChild.childAlive/restarts (and heard when watched)",
  );

  let escalates_error = replay("initEscalatesError");
  assert_eq!(
    escalates_error.divergences,
    BTreeSet::from([(String::from("failChildWithError"), vec![String::from("childAlive"), String::from("restarts")])]),
    "`initEscalatesError` must diverge on failChildWithError.childAlive/restarts",
  );
}
