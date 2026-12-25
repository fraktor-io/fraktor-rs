// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays crates/actor/testkit-typed/specs/interface/failure_description_contract.qnt on the
//! system of a real `ActorTestKit` (#1796, #2580): each `panicWith` spawns an
//! actor that panics with a value of a kind and sends it to the system by a
//! route, and the Error the system publishes must describe it as the model
//! says.

use std::{
  any::{type_name, Any},
  error::Error as StdError,
  fmt, io, mem,
  panic::panic_any,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    logging::{Error, LogEvent},
    setup::ActorSystemSetup,
    supervision::FailureDescriptions,
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed::behavior::{Behavior, Behaviors, SupervisorStrategy};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestException};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Divergence, Recorder, Walks, SAMPLES, SEED};

const SPEC: &str = "specs/interface/failure_description_contract.qnt";
const STEPS: usize = 8;

/// The type the given setup lists.
#[derive(Debug)]
struct Listed;

impl fmt::Display for Listed {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("listed")
  }
}

/// A type no setup lists.
#[derive(Debug)]
struct Unlisted;

/// The type the supervisors handle, which no actor here fails with.
#[derive(Debug)]
struct Handled;

/// Panics with a value of `kind`; its text, and the name of its type.
fn panic_with(kind: &str) -> io::Result<(fn(), &'static str, &'static str)> {
  Ok(match kind {
    | "text" => (|| panic_any("text"), "text", type_name::<&str>()),
    | "testException" => {
      (|| panic_any(TestException::new("test exception")), "test exception", type_name::<TestException>())
    },
    | "boxedError" => (
      || panic_any(Box::<dyn StdError + Send + Sync>::from("boxed error")),
      "boxed error",
      type_name::<Box<dyn StdError + Send + Sync>>(),
    ),
    | "listed" => (|| panic_any(Listed), "listed", type_name::<Listed>()),
    | "unlisted" => (|| panic_any(Unlisted), "", type_name::<Unlisted>()),
    | other => return Err(io::Error::other(format!("the driver does not know the kind `{other}`"))),
  })
}

/// An actor whose failure goes to the system by `route`.
fn failing(route: &str, raise: fn()) -> io::Result<Behavior<()>> {
  let fails = move || {
    Behaviors::receive_message(move |()| -> Behavior<()> {
      raise();
      Behaviors::same()
    })
  };
  match route {
    | "plain" => Ok(fails()),
    | "supervised" => Ok(Behaviors::supervise(fails()).on_failure::<Handled>(SupervisorStrategy::restart())),
    | "unstashed" => Ok(Behaviors::with_stash(1, move |stash| {
      Behaviors::receive(move |ctx, ()| {
        stash.stash(());
        stash.unstash_all(ctx, fails())
      })
    })),
    | other => Err(io::Error::other(format!("the driver does not know the route `{other}`"))),
  }
}

/// Fails one actor of `kit`, and returns how the Error the system published
/// describes the value.
fn described(kit: &ActorTestKit, kind: &str, route: &str) -> io::Result<String> {
  let (raise, text, name) = panic_with(kind)?;
  let logged = Arc::new(Mutex::new(Vec::new()));
  let record = Arc::clone(&logged);
  let classic = kit.system().classic();
  let system = classic.downgrade();
  let listener = system.function_ref("failures", move |_: Option<&ClassicActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      let description = (error.message().map(str::to_owned), error.cause_name().map(str::to_owned));
      record.lock().expect("lock logged").push(description);
    }
  });
  assert!(classic.event_stream().subscribe(Some(listener.clone()), EventClass::of::<Error>()));
  kit.spawn(failing(route, raise)?).tell(());
  system.run_until_idle();
  classic.event_stream().unsubscribe_all(Some(listener));
  let logged = mem::take(&mut *logged.lock().expect("lock logged"));
  let [(message, cause_name)] = logged.as_slice() else {
    return Err(io::Error::other(format!("one Error for the failure of {kind}, not {logged:?}")));
  };
  let outcome = match (message.as_deref(), cause_name.as_deref()) {
    | (Some(message), Some(cause)) if message == text && cause == name => "own",
    | (None, Some(cause)) if cause == type_name::<Box<dyn Any + Send>>() => "erased",
    | _ => "placeholder",
  };
  Ok(outcome.to_owned())
}

/// The descriptions of the failures so far.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
struct Observed {
  described: Vec<String>,
}

#[derive(Default)]
struct Descriptions {
  kit: Option<ActorTestKit>,
  observed: Observed,
}

impl Descriptions {
  fn start(&mut self, setup: ActorSystemSetup) {
    self.kit = Some(ActorTestKit::with_setup("FailureDescriptionMbt", setup));
  }

  fn panic_with(&mut self, kind: &str, route: &str) -> io::Result<()> {
    let kit = self.kit.as_ref().ok_or_else(|| io::Error::other("a walk starts the kit first"))?;
    self.observed.described.push(described(kit, kind, route)?);
    Ok(())
  }
}

/// The text a step picked for `name`.
fn pick(step: &dyn StepView, name: &str) -> Result<String> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(String::deserialize(value.clone())?)
}

impl ReplayDriver for Descriptions {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | init if init.starts_with("init") => *self = Self::default(),
      | "startListing" => {
        self.start(ActorSystemSetup::empty().with_setup(FailureDescriptions::empty().with::<Listed>()));
      },
      | "startPlain" => self.start(ActorSystemSetup::empty()),
      | "panicWith" => {
        let (kind, route) = (pick(step, "kind")?, pick(step, "route")?);
        self.panic_with(&kind, &route)?;
      },
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Descriptions {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Descriptions> for Observed {
  fn from_driver(driver: &Descriptions) -> Result<Self> {
    Ok(driver.observed.clone())
  }
}

/// Replays the walks that start with the action `init` of the spec.
fn replay(init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(Descriptions::default());
  let outcome = {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(
        env!("CARGO_MANIFEST_DIR"),
        &(Config {
          test_name: format!("failure_description {init}"),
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
          test_name: format!("failure_description {init}"),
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
fn failure_description_matches_quint_spec() {
  let walks = replay("init");
  assert!(walks.divergences.is_empty(), "the system diverges at {:?}", walks.divergences);
  let expected = ["init", "panicWith", "startListing", "startPlain"];
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "the walks take every action");
}

/// Each broken rule must part from the system, and only in a description.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn failure_description_rejects_each_mutant() {
  let expected: Divergence = ("panicWith".to_owned(), vec!["described".to_owned()]);
  for mutant in ["initKitListsNothing", "initSupervisorHides", "initUnstashHides"] {
    let found = replay(mutant).divergences;
    assert_eq!(found, [expected.clone()].into(), "`{mutant}` diverges only where a failure is described");
  }
}
