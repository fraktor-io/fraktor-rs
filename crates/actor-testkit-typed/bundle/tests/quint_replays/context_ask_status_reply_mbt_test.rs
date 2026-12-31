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

//! Replays crates/actor-typed/kernel/specs/interface/context_ask_status_reply_contract.qnt on an
//! `ActorTestKit`, whose dispatcher has threads of its own (#3872): an actor asks with
//! `ask_with_status`, and the replay sends the reply that the model picked and keeps what the model
//! says that somebody else holds.

use std::{error::Error, io, result::Result as StdResult, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef as ClassicActorRef, message::Message, pattern::StatusReply,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, TestError};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Divergence, Recorder, Walks, SEED};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/context_ask_status_reply_contract.qnt";
const SAMPLES: usize = 100;
const STEPS: usize = 12;
const VALUE: u32 = 42;
const SHARED_PAYLOAD: &str = "ask response payload is still shared and cannot be moved out by value";
const MUTANTS: [&str; 5] =
  ["HeldValueHasAnotherType", "AnotherTypeIsOnlyHeld", "HeldErrorIsLost", "OwnValueIsShared", "HeldValueArrives"];

type Failure = Arc<dyn Error + Send + Sync>;
type Address = ActorRef<StatusReply<u32>>;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Form {
  InMessage,
  Typed,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Content {
  RightValue,
  OtherValue,
  AnError,
  NoStatus,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum Holder {
  Nobody,
  HoldsReply,
  HoldsValue,
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Reply {
  form: Form,
  content: Content,
  holder: Holder,
}

impl Reply {
  /// The message to send, and what somebody else holds of it.
  fn messages(self) -> (Message, Option<Message>) {
    let value = match self.content {
      | Content::OtherValue => Message::new("another type"),
      | _ => Message::new(VALUE),
    };
    let held_value = (self.holder == Holder::HoldsValue).then(|| value.clone());
    let error = || TestError::new("boho");
    let reply = match (self.content, self.form) {
      | (Content::NoStatus, _) => value,
      | (Content::AnError, Form::InMessage) => Message::new(StatusReply::<Message>::error(error())),
      | (Content::AnError, Form::Typed) => Message::new(StatusReply::<u32>::error(error())),
      | (Content::RightValue, Form::Typed) => Message::new(StatusReply::success(VALUE)),
      | (Content::OtherValue, Form::Typed) => Message::new(StatusReply::success("another type")),
      | (_, Form::InMessage) => Message::new(StatusReply::success(value)),
    };
    let held = if self.holder == Holder::HoldsReply { Some(reply.clone()) } else { held_value };
    (reply, held)
  }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag")]
enum Outcome {
  #[default]
  NotAsked,
  Waiting,
  GotValue,
  GotError,
  SharedPayloadError,
  AdaptionFailed,
}

/// What the asker shows.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
struct Observed {
  outcome: Outcome,
}

/// What the asker told of the end of an ask.
#[derive(Debug)]
enum Told {
  Function(StdResult<u32, Failure>),
  AdaptionFailure,
}

impl Told {
  /// The outcome in the words of the model. Each one has a form of its own, so that no two of them
  /// pass for each other.
  fn outcome(self) -> io::Result<Outcome> {
    match self {
      | Self::AdaptionFailure => Ok(Outcome::AdaptionFailed),
      | Self::Function(Ok(VALUE)) => Ok(Outcome::GotValue),
      | Self::Function(Err(failure)) if failure.is::<TestError>() => Ok(Outcome::GotError),
      | Self::Function(Err(failure)) if failure.to_string() == SHARED_PAYLOAD => Ok(Outcome::SharedPayloadError),
      | Self::Function(other) => Err(io::Error::other(format!("no outcome of the model: {other:?}"))),
    }
  }
}

enum Command {
  Ask,
  Got(StdResult<u32, Failure>),
}

fn asker(target: ActorRef<Address>, timeout: Duration, told: ActorRef<Told>) -> Behavior<Command> {
  let signals = told.clone();
  Behaviors::receive_with_signal(
    move |ctx: &mut dyn ActorContext<Command>, command| {
      match command {
        | Command::Ask => ctx.ask_with_status(&target, timeout, |reply_to| reply_to, Command::Got),
        | Command::Got(result) => told.tell(Told::Function(result)),
      }
      Behaviors::same()
    },
    move |_, signal| match signal {
      | Signal::MessageAdaptionFailure(_) => {
        signals.tell(Told::AdaptionFailure);
        Behaviors::same()
      },
      | _ => Behaviors::unhandled(),
    },
  )
}

struct Scene {
  asker: ActorRef<Command>,
  questions: TestProbe<Address>,
  told: TestProbe<Told>,
  reply_to: Option<ClassicActorRef>,
  outcome: Outcome,
  _kit: ActorTestKit,
}

impl Scene {
  fn start() -> Self {
    let kit = ActorTestKit::new("ContextAskStatusReplyMbt");
    let (questions, told) = (kit.create_test_probe::<Address>(), kit.create_test_probe::<Told>());
    let timeout = kit.test_kit_settings().dilated(Duration::from_secs(30));
    let asker = kit.spawn(asker(questions.actor_ref().clone(), timeout, told.actor_ref().clone()));
    Self { asker, questions, told, reply_to: None, outcome: Outcome::NotAsked, _kit: kit }
  }

  fn ask(&mut self) {
    self.asker.tell(Command::Ask);
    self.reply_to = self.questions.receive_message().classic_ref();
    self.outcome = Outcome::Waiting;
  }

  fn answer(&mut self, reply: Reply) -> io::Result<()> {
    let reply_to = self.reply_to.take().ok_or_else(|| io::Error::other("a reply needs an ask"))?;
    let (message, held) = reply.messages();
    reply_to.tell(message, reply_to.no_sender());
    self.outcome = self.told.receive_message().outcome()?;
    drop(held);
    Ok(())
  }
}

#[derive(Default)]
struct StatusReplies(Option<Scene>);

impl StatusReplies {
  fn scene(&mut self) -> io::Result<&mut Scene> {
    self.0.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))
  }
}

impl ReplayDriver for StatusReplies {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => self.0 = Some(Scene::start()),
      | "ask" => self.scene()?.ask(),
      | answer if answer == "answer" || answer.starts_with("mutant") => {
        let reply = step.nondet_pick("reply").ok_or_else(|| io::Error::other("the step picks no `reply`"))?;
        self.scene()?.answer(Reply::deserialize(reply.clone())?)?;
      },
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for StatusReplies {
  type State = Observed;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<StatusReplies> for Observed {
  fn from_driver(driver: &StatusReplies) -> Result<Self> {
    let scene = driver.0.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(Self { outcome: scene.outcome })
  }
}

/// Replays the walks of the action `step` of the spec.
fn replay(step: &str) -> Walks {
  let (recorder, walks) = Recorder::over(StatusReplies::default());
  let config = Config {
    test_name: format!("context_ask_status_reply {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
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
fn context_ask_status_reply_matches_quint_spec() {
  let walks = replay("step");
  assert!(walks.divergences.is_empty(), "the asker diverges at {:?}", walks.divergences);
  assert_eq!(walks.actions, ["init", "ask", "answer"].map(str::to_owned).into(), "the walks take every action");
}

/// Each broken model must part from the asker at its own reply. The first one is the asker from
/// before #3872. The last two confuse a value with the shared-payload error, one in each direction.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn context_ask_status_reply_rejects_each_mutant() {
  for mutant in MUTANTS {
    let divergence: Divergence = (format!("mutant{mutant}"), vec!["outcome".to_owned()]);
    assert_eq!(replay(&format!("mutantStep{mutant}")).divergences, [divergence].into());
  }
}
