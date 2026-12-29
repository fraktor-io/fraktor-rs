// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays crates/actor-typed/kernel/specs/interface/watch_with_failure_text_contract.qnt on
//! the system of a real `ActorTestKit` (#1574, #2604): a typed watcher registers
//! its messages with `watch_with`, `watch_with_debug`, `watch_with_any` or
//! `watch`, and the two sides of the failure that the system logs must render
//! them as the model says.

use std::{
  any::{type_name, Any},
  io,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef as ClassicActorRef,
  actor::logging::{Error, LogEvent},
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use crate::walks::{Divergence, Recorder, Walks, SAMPLES, SEED};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/watch_with_failure_text_contract.qnt";
const STEPS: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq)]
struct Stop;

/// A termination message with `PartialEq`.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Value {
  First,
  Second,
}

/// A termination message without `PartialEq`, because `io::Error` has none.
struct Object(#[expect(dead_code, reason = "the type matters here, not the value")] io::Error);

fn object(value: Value) -> Object {
  Object(io::Error::other(format!("{value:?}")))
}

/// The messages of the watcher. They have `PartialEq` when `M` does.
#[derive(Debug, PartialEq)]
enum Command<M> {
  Watch(ActorRef<Stop>),
  WatchWith(ActorRef<Stop>, M),
  Gone(M),
}

/// How a watcher registers a message.
type Register<M> = fn(&mut dyn ActorContext<Command<M>>, &ActorRef<Stop>, M);

fn watcher<M: Send + 'static>(register: Register<M>) -> Behavior<Command<M>> {
  Behaviors::receive(move |context, message: Command<M>| match message {
    | Command::Watch(target) => {
      context.watch(&target);
      Behaviors::same()
    },
    | Command::WatchWith(target, message) => {
      register(context, &target, message);
      Behaviors::same()
    },
    | Command::Gone(_) => Behaviors::stopped(),
  })
}

/// A watcher whose message type is the shared message of the kernel, so that a
/// request can bring the registered object again.
fn shared_watcher() -> Behavior<Message> {
  Behaviors::receive(|context, message: Message| {
    match message.downcast_ref::<Command<Message>>() {
      | Some(Command::Watch(target)) => context.watch(target),
      | Some(Command::WatchWith(target, object)) => context.watch_with_any(target, object.clone()),
      | _ => return Behaviors::stopped(),
    }
    Behaviors::same()
  })
}

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Messages {
  Values,
  PrintedValues,
  Objects,
  SharedObjects,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Request {
  Plain,
  First,
  Second,
}

/// What one side of a failure shows.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag")]
enum Side {
  #[default]
  NoText,
  NoneText,
  TypeName,
  FirstValue,
  SecondValue,
  Envelope,
}

impl Side {
  fn of(side: &str) -> io::Result<Self> {
    let is_type = |name: &str| side == format!("Some({name})");
    let is_value = |value| side == format!("Some({:?})", Command::Gone(value));
    if side == "None" {
      Ok(Self::NoneText)
    } else if [type_name::<Command<Value>>(), type_name::<Command<Object>>(), type_name::<Object>()]
      .into_iter()
      .any(is_type)
    {
      Ok(Self::TypeName)
    } else if is_value(Value::First) {
      Ok(Self::FirstValue)
    } else if is_value(Value::Second) {
      Ok(Self::SecondValue)
    } else if side.contains("ErasedWatchMessage") || is_type(type_name::<Box<dyn Any + Send>>()) {
      Ok(Self::Envelope)
    } else {
      Err(io::Error::other(format!("no side of the model renders `{side}`")))
    }
  }

  /// The two sides of the whole text of `checkWatchingSame`
  /// (`DeathWatch.scala:128-131`), for a watch of `target` by `watcher`.
  fn both(text: &str, watcher: &str, target: &str) -> io::Result<(Self, Self)> {
    let start = format!("Watch({watcher}, {target}) termination message was not overwritten from [");
    let end = "]. If this was intended, unwatch first before using `watch` / `watchWith` with another message.";
    let sides =
      text.strip_prefix(&start).and_then(|rest| rest.strip_suffix(end)).and_then(|rest| rest.split_once("] to ["));
    let (from, to) = sides.ok_or_else(|| io::Error::other(format!("not the text of checkWatchingSame: {text}")))?;
    Ok((Self::of(from)?, Self::of(to)?))
  }
}

/// What the system shows: whether the watcher failed, and the text it logged.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(from = "Model")]
struct Observed {
  failed: bool,
  from_text: Side,
  to_text: Side,
}

/// The watcher of the model, of which a user sees only whether it failed.
#[derive(Deserialize)]
#[serde(tag = "tag")]
enum Watcher {
  NotStarted,
  Idle,
  Watching,
  Failed,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Model {
  watcher: Watcher,
  from_text: Side,
  to_text: Side,
}

impl From<Model> for Observed {
  fn from(Model { watcher, from_text, to_text }: Model) -> Self {
    Self { failed: matches!(watcher, Watcher::Failed), from_text, to_text }
  }
}

/// How a failure of the kernel names the actor.
fn shown<T: 'static>(actor: &ActorRef<T>) -> String {
  actor.to_classic().expect("an actor of the kit has a classic reference").to_string()
}

type SendRequest = Box<dyn Fn(Request)>;

/// A kit with a target and one watcher.
struct Scene {
  kit: ActorTestKit,
  failures: Arc<Mutex<Vec<String>>>,
  target: ActorRef<Stop>,
  /// Sends the watcher a request, and the text that names the watcher.
  watcher: Option<(SendRequest, String)>,
}

impl Scene {
  fn start() -> Self {
    let kit = ActorTestKit::new("WatchWithFailureTextMbt");
    let failures = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&failures);
    let classic = kit.system().classic();
    let listener =
      classic.downgrade().function_ref("failures", move |_: Option<&ClassicActorRef>, message: Message| {
        if let Some(text) = message.downcast_ref::<Error>().and_then(LogEvent::message) {
          record.lock().expect("lock failures").push(text.to_owned());
        }
      });
    assert!(classic.event_stream().subscribe(Some(listener), EventClass::of::<Error>()));
    let target = kit.spawn(Behaviors::receive(|_, Stop| Behaviors::stopped()));
    Self { kit, failures, target, watcher: None }
  }

  /// Spawns a watcher that makes the message of a request with `message`.
  fn spawn<M: Send + 'static>(&mut self, register: Register<M>, message: fn(Value) -> M) {
    let watcher = self.kit.spawn(watcher(register));
    let shown = shown(&watcher);
    self.send_requests(watcher, shown, message);
  }

  /// Spawns a watcher of shared messages, which registers the two objects that
  /// it is given again and again.
  fn spawn_shared(&mut self) {
    let requests = self.kit.create_test_probe::<ActorRef<Command<Message>>>();
    let ready = requests.actor_ref().clone();
    let watcher = self.kit.spawn(Behaviors::setup(move |context| {
      ready.tell(context.message_adapter(Message::new::<Command<Message>>));
      shared_watcher()
    }));
    let objects = [Value::First, Value::Second].map(|value| Message::new(object(value)));
    self.send_requests(requests.receive_message(), shown(&watcher), move |value| objects[value as usize].clone());
  }

  fn send_requests<M: Send + 'static>(
    &mut self,
    watcher: ActorRef<Command<M>>,
    shown: String,
    message: impl Fn(Value) -> M + 'static,
  ) {
    let target = self.target.clone();
    let request = move |request| {
      watcher.tell(match request {
        | Request::Plain => Command::Watch(target.clone()),
        | Request::First => Command::WatchWith(target.clone(), message(Value::First)),
        | Request::Second => Command::WatchWith(target.clone(), message(Value::Second)),
      });
    };
    self.watcher = Some((Box::new(request), shown));
  }

  fn start_watcher(&mut self, messages: Messages) {
    let value = |value| value;
    match messages {
      | Messages::Values => {
        self.spawn(|context, target, value| context.watch_with(target, Command::Gone(value)), value);
      },
      | Messages::PrintedValues => {
        self.spawn(|context, target, value| context.watch_with_debug(target, Command::Gone(value)), value);
      },
      | Messages::Objects => {
        self.spawn(|context, target, object| context.watch_with_any(target, Command::Gone(object)), object)
      },
      | Messages::SharedObjects => self.spawn_shared(),
    }
  }

  fn observed(&self) -> io::Result<Observed> {
    let failures = self.failures.lock().expect("lock failures");
    match (failures.as_slice(), &self.watcher) {
      | ([], _) => Ok(Observed::default()),
      | ([text], Some((_, watcher))) => {
        let (from_text, to_text) = Side::both(text, watcher, &shown(&self.target))?;
        Ok(Observed { failed: true, from_text, to_text })
      },
      | (more, _) => Err(io::Error::other(format!("the watcher fails once: {more:?}"))),
    }
  }
}

#[derive(Default)]
struct WatchTexts {
  scene: Option<Scene>,
}

impl WatchTexts {
  fn scene(&mut self) -> io::Result<&mut Scene> {
    self.scene.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))
  }
}

/// The value that a step picked for `name`.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for WatchTexts {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => self.scene = Some(Scene::start()),
      | "start" => self.scene()?.start_watcher(pick(step, "messages")?),
      | request if request == "watchWith" || request.starts_with("mutant") => {
        let request = pick(step, "request")?;
        let scene = self.scene()?;
        let (watcher, _) = scene.watcher.as_ref().ok_or_else(|| io::Error::other("a request needs a watcher"))?;
        watcher(request);
        scene.kit.system().classic().downgrade().run_until_idle();
      },
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for WatchTexts {
  type State = Observed;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<WatchTexts> for Observed {
  fn from_driver(driver: &WatchTexts) -> Result<Self> {
    let scene = driver.scene.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(scene.observed()?)
  }
}

/// Replays the walks of the action `step` of the spec.
fn replay(step: &str) -> Walks {
  let (recorder, walks) = Recorder::over(WatchTexts::default());
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(
      env!("CARGO_MANIFEST_DIR"),
      &Config {
        test_name: format!("watch_with_failure_text {step}"),
        gen_config: RunConfig {
          spec: SPEC.to_string(),
          main: None,
          init: None,
          step: Some(step.to_owned()),
          max_samples: Some(SAMPLES),
          max_steps: Some(STEPS),
          seed: SEED.to_owned(),
        },
      },
      recorder,
    )
  } else {
    run_test(
      recorder,
      Config {
        test_name: format!("watch_with_failure_text {step}"),
        gen_config: RunConfig {
          spec: SPEC.to_string(),
          main: None,
          init: None,
          step: Some(step.to_owned()),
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
fn watch_with_failure_text_matches_quint_spec() {
  let walks = replay("step");
  assert!(walks.divergences.is_empty(), "the system diverges at {:?}", walks.divergences);
  assert_eq!(walks.actions, ["init", "start", "watchWith"].map(str::to_owned).into(), "the walks take every action");
}

/// Each broken model must part from the system at its own request: the text
/// from before #1574 in the sides alone, and the watcher that takes another
/// object for the registered one in the failure that it lacks (#2604), and the
/// one that refuses the registered object itself in the failure that it adds.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn watch_with_failure_text_rejects_each_mutant() {
  let at = |mutant: &str, fields: &[&str]| -> Divergence {
    (mutant.to_owned(), fields.iter().map(|field| (*field).to_owned()).collect())
  };
  let texts: [&[&str]; 3] = [&["from_text"], &["to_text"], &["from_text", "to_text"]];
  let renders_envelope = texts.map(|fields| at("mutantRendersEnvelope", fields));
  assert_eq!(replay("mutantStepRendersEnvelope").divergences, renders_envelope.into());
  let takes_another = at("mutantTakesAnotherObjectForTheSame", &["failed", "from_text", "to_text"]);
  assert_eq!(replay("mutantStepTakesAnotherObjectForTheSame").divergences, [takes_another].into());
  let refuses_same = at("mutantRefusesTheSameObject", &["failed", "from_text", "to_text"]);
  assert_eq!(replay("mutantStepRefusesTheSameObject").divergences, [refuses_same].into());
}
