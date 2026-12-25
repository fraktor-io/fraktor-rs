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

//! Replays `crates/actor/typed/specs/interface/message_adaption_failure_contract.qnt` (#2316,
//! #2793) through `quint-connect` against `ActorAdapter` in
//! `fraktor-actor-typed`.

use std::{
  collections::BTreeSet,
  io,
  panic::panic_any,
  result,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    supervision::{ActorError, Directive, SupervisorStrategy},
    Actor, ActorContext as ClassicActorContext, Props as ClassicProps,
  },
  message::Message,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  adapter::{
    classic::{ClassicActorContextOps, ClassicActorRefOps, ClassicActorSystemOps},
    typed::TypedActorRefOps,
  },
  behavior::{Behavior, Behaviors, Signal},
  props::Props,
};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::TestException;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Divergence, Recorder, Walks, SAMPLES, SEED};

const SPEC: &str = "../typed/specs/interface/message_adaption_failure_contract.qnt";
const STEPS: usize = 6;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  consulted: bool,
  handled: Vec<String>,
  signals: Vec<String>,
  starts: i64,
  status: String,
}

#[derive(Clone, Copy, Debug)]
enum Origin {
  Anonymous,
  Named,
  FromTyped,
}

#[derive(Clone, Copy, Debug)]
enum Mode {
  Default,
  Handles,
  Reenters,
}

#[derive(Clone, Copy, Debug)]
enum ChildMsg {
  Adapted,
  Reentered,
}

#[derive(Default)]
struct Shared {
  child: Mutex<Option<ActorRef<ChildMsg>>>,
  adapter: Mutex<Option<ActorRef<u32>>>,
  starts: AtomicUsize,
  consulted: AtomicBool,
  handled: Mutex<Vec<String>>,
  signals: Mutex<Vec<String>>,
}

impl Shared {
  fn adapter(&self) -> ActorRef<u32> {
    self.adapter.lock().unwrap().clone().expect("the child registered its adapter")
  }

  fn child(&self) -> ActorRef<ChildMsg> {
    self.child.lock().unwrap().clone().expect("the child was started")
  }
}

fn child(shared: Arc<Shared>, mode: Mode) -> Behavior<ChildMsg> {
  Behaviors::setup(move |context| {
    shared.starts.fetch_add(1, Ordering::SeqCst);
    let adapter = context.message_adapter(|n: u32| {
      if n == 0 {
        panic_any(TestException::new("adapt fails"));
      }
      ChildMsg::Adapted
    });
    *shared.adapter.lock().unwrap() = Some(adapter);
    let on_message = Arc::clone(&shared);
    let on_signal = Arc::clone(&shared);
    Behaviors::receive_with_signal(
      move |_context, message| {
        let label = match message {
          | ChildMsg::Adapted => "adapted",
          | ChildMsg::Reentered => "reentered",
        };
        on_message.handled.lock().unwrap().push(label.to_owned());
        Behaviors::same()
      },
      move |context, signal| {
        let Signal::MessageAdaptionFailure(failure) = signal else {
          return Behaviors::unhandled();
        };
        let kind = if failure.exception().is::<TestException>() { "adapter" } else { "wrong-type" };
        on_signal.signals.lock().unwrap().push(format!("MessageAdaptionFailure({kind})"));
        match mode {
          | Mode::Default => Behaviors::unhandled(),
          | Mode::Handles => Behaviors::same(),
          | Mode::Reenters => {
            context.self_ref().tell(ChildMsg::Reentered);
            Behaviors::same()
          },
        }
      },
    )
  })
}

#[derive(Clone, Copy, Debug)]
struct Spawn {
  named: bool,
  mode: Mode,
}

struct ClassicParent {
  shared: Arc<Shared>,
}

impl Actor for ClassicParent {
  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(spawn) = message.downcast_ref::<Spawn>() {
      let behavior = child(Arc::clone(&self.shared), spawn.mode);
      let reference = if spawn.named {
        context.spawn(behavior, "child", &Props::empty()).expect("the name is free")
      } else {
        context.spawn_anonymous(behavior, &Props::empty())
      };
      *self.shared.child.lock().unwrap() = Some(reference);
    }
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let shared = Arc::clone(&self.shared);
    SupervisorStrategy::default_strategy().with_decider(move |_child: &ClassicActorRef, _cause| {
      shared.consulted.store(true, Ordering::SeqCst);
      Directive::Restart
    })
  }
}

fn typed_parent(shared: Arc<Shared>, mode: Mode) -> Behavior<()> {
  let on_signal = Arc::clone(&shared);
  Behaviors::receive_with_signal(
    move |context, ()| {
      let reference = context.spawn_anonymous(child(Arc::clone(&shared), mode));
      context.watch(&reference);
      *shared.child.lock().unwrap() = Some(reference);
      Behaviors::same()
    },
    move |_context, signal| {
      if matches!(signal, Signal::ChildFailed(_)) {
        on_signal.consulted.store(true, Ordering::SeqCst);
        return Behaviors::same();
      }
      Behaviors::unhandled()
    },
  )
}

struct Harness {
  spec: FraktorSpec,
  shared: Arc<Shared>,
}

impl Harness {
  fn new() -> Self {
    Self { spec: FraktorSpec::new("MessageAdaptionFailureMbt"), shared: Arc::new(Shared::default()) }
  }

  fn spawn(&mut self, origin: Origin, mode: Mode) {
    match origin {
      | Origin::Anonymous | Origin::Named => {
        let shared = Arc::clone(&self.shared);
        let parent =
          self.spec.system_mut().actor_of(ClassicProps::new(move || ClassicParent { shared: Arc::clone(&shared) }));
        parent.tell(Spawn { named: matches!(origin, Origin::Named), mode }, parent.no_sender());
      },
      | Origin::FromTyped => {
        let parent =
          self.spec.system_mut().spawn_anonymous(typed_parent(Arc::clone(&self.shared), mode), &Props::empty());
        parent.tell(());
      },
    }
  }

  fn observe(&self) -> Observed {
    let child = self.shared.child.lock().unwrap().clone().and_then(|child| child.to_classic());
    let status = match child {
      | None => "absent",
      | Some(child) if child.is_terminated() => "stopped",
      | Some(_) => "running",
    };
    Observed {
      consulted: self.shared.consulted.load(Ordering::SeqCst),
      handled: self.shared.handled.lock().unwrap().clone(),
      signals: self.shared.signals.lock().unwrap().clone(),
      starts: i64::try_from(self.shared.starts.load(Ordering::SeqCst)).expect("starts fits in i64"),
      status: status.to_owned(),
    }
  }
}

impl Drop for Harness {
  fn drop(&mut self) {
    self.spec.terminate();
  }
}

#[derive(Default)]
struct MessageAdaptionDriver(Option<Harness>);

impl ReplayDriver for MessageAdaptionDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action.starts_with("init") {
      self.0 = Some(Harness::new());
      return Ok(());
    }
    let run = self.0.as_mut().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    match action {
      | "spawnAnonymousDefault" => run.spawn(Origin::Anonymous, Mode::Default),
      | "spawnNamedDefault" => run.spawn(Origin::Named, Mode::Default),
      | "spawnFromTypedDefault" => run.spawn(Origin::FromTyped, Mode::Default),
      | "spawnNamedHandles" => run.spawn(Origin::Named, Mode::Handles),
      | "spawnAnonymousReenters" => run.spawn(Origin::Anonymous, Mode::Reenters),
      | "spawnNamedReenters" => run.spawn(Origin::Named, Mode::Reenters),
      | "tellAdapted" => run.shared.adapter().tell(1),
      | "failAdapter" => run.shared.adapter().tell(0),
      | "failWrongType" => {
        let classic = run.shared.child().to_classic().expect("the child runs in a kernel system");
        classic.to_typed::<u32>().tell(7);
      },
      | "failThenTell" => {
        let adapter = run.shared.adapter();
        adapter.tell(0);
        adapter.tell(1);
      },
      | "failThroughDroppedRef" => {
        let adapter = run.shared.adapter();
        adapter.tell(0);
        drop(adapter);
      },
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    run.spec.system_mut().run_until_idle();
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for MessageAdaptionDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<MessageAdaptionDriver> for Observed {
  fn from_driver(driver: &MessageAdaptionDriver) -> Result<Self> {
    let run = driver.0.as_ref().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    Ok(run.observe())
  }
}

fn replay(init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(MessageAdaptionDriver::default());
  let outcome = {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(
        env!("CARGO_MANIFEST_DIR"),
        &(Config {
          test_name: format!("message_adaption_failure {init}"),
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
          test_name: format!("message_adaption_failure {init}"),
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
fn message_adaption_failure_matches_quint_spec() {
  let walks = replay("init");
  assert!(walks.divergences.is_empty(), "the adapter diverges at {:?}", walks.divergences);
  let expected = [
    "failAdapter",
    "failThenTell",
    "failThroughDroppedRef",
    "failWrongType",
    "init",
    "spawnAnonymousDefault",
    "spawnAnonymousReenters",
    "spawnFromTypedDefault",
    "spawnNamedDefault",
    "spawnNamedHandles",
    "spawnNamedReenters",
    "tellAdapted",
  ];
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "the walks take every action");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn message_adaption_failure_rejects_each_mutant() {
  type Way = (&'static str, &'static [&'static str]);
  let to_set = |ways: &[Way]| -> BTreeSet<Divergence> {
    ways.iter().map(|(a, fs)| ((*a).to_owned(), fs.iter().map(|f| (*f).to_owned()).collect())).collect()
  };

  let named_fails = replay("initNamedFailsToParent").divergences;
  let allowed_named = to_set(&[
    ("failAdapter", &["consulted"]),
    ("failWrongType", &["consulted"]),
    ("failThenTell", &["consulted"]),
    ("failThroughDroppedRef", &["consulted"]),
  ]);
  assert!(!named_fails.is_empty(), "initNamedFailsToParent must diverge on consulted");
  assert!(
    named_fails.is_subset(&allowed_named),
    "initNamedFailsToParent diverged outside expected (action, fields): {named_fails:?}"
  );

  let skips_behavior = replay("initFailureSkipsBehavior").divergences;
  let allowed_skips =
    to_set(&[("failAdapter", &["signals"]), ("failThenTell", &["signals"]), ("failThroughDroppedRef", &["signals"])]);
  assert!(!skips_behavior.is_empty(), "initFailureSkipsBehavior must diverge on signals");
  assert!(
    skips_behavior.is_subset(&allowed_skips),
    "initFailureSkipsBehavior diverged outside expected (action, fields): {skips_behavior:?}"
  );

  let handles_behind = replay("initHandlesBehindStopped").divergences;
  assert_eq!(
    handles_behind,
    to_set(&[("failThenTell", &["handled"])]),
    "initHandlesBehindStopped must diverge on failThenTell handled"
  );

  let wrong_type_signals = replay("initWrongTypeSignalsAdaptionFailure").divergences;
  let allowed_wrong_type = to_set(&[
    ("failWrongType", &["signals"]),
    ("failWrongType", &["signals", "status"]),
    ("failWrongType", &["handled", "signals", "status"]),
  ]);
  assert!(!wrong_type_signals.is_empty(), "initWrongTypeSignalsAdaptionFailure must diverge on failWrongType");
  assert!(
    wrong_type_signals.is_subset(&allowed_wrong_type),
    "initWrongTypeSignalsAdaptionFailure diverged outside expected (action, fields): {wrong_type_signals:?}"
  );
}
