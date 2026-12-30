// SPDX-License-Identifier: Apache-2.0

//! Replays walks of a model on an actor of a `stream_typed_*` example and its real stream.

use std::{fmt, io, thread};

use fraktor_actor_kernel::kernel::actor::{
  actor_system::{configuration::LoggingSettings, WeakActorSystem},
  logging::LogLevel,
  setup::ActorSystemSetup,
};
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_stream_kernel::kernel::materializer::StreamMaterializer;
use fraktor_stream_typed::StreamTypedBundle;
use fraktor_stream_typed_kernel::materializer::TypedMaterializer;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use quint_connect::{
  runner::{Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::de::DeserializeOwned;

use super::replay_log::{Compared, Fields, SharedLog};

/// The test sends it to the output itself, behind everything that the actor has reported before.
const END: &str = "end of the reports";

/// The actor system of all walks of one replay, without log output.
pub struct Streams {
  pub kit: ActorTestKit,
  materializer: TypedMaterializer,
}

impl Streams {
  fn new(name: &str) -> Self {
    let quiet = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
    let kit = ActorTestKit::with_setup(name, quiet);
    let materializer = StreamTypedBundle::system_materializer(kit.system()).expect("the materializer starts");
    Self { kit, materializer }
  }

  pub fn materializer(&self) -> &StreamMaterializer {
    self.materializer.stream_materializer()
  }

  /// Runs the actors on this thread until they have no more work, and returns what `output` got meanwhile.
  pub fn settle(&self, output: &TestProbe<String>) -> Result<Vec<String>> {
    self.system()?.run_until_idle();
    output.actor_ref().tell(END.to_owned());
    let mut lines = Vec::new();
    loop {
      let line = output.receive_message();
      if line == END {
        return Ok(lines);
      }
      lines.push(line);
    }
  }

  /// Tells whether `actor` has stopped.
  pub fn has_stopped<T: 'static>(&self, actor: &ActorRef<T>) -> Result<bool> {
    let actor = actor.classic_ref().ok_or_else(|| io::Error::other("the reference has no actor"))?;
    Ok(self.system()?.is_actor_terminated(&actor))
  }

  fn system(&self) -> io::Result<WeakActorSystem> {
    let supervisor = self.materializer().supervisor();
    Ok(supervisor.ok_or_else(|| io::Error::other("the materializer has stopped"))?.system().clone())
  }
}

impl Drop for Streams {
  fn drop(&mut self) {
    if !thread::panicking() {
      self.materializer.shutdown();
      self.kit.shutdown_test_kit();
    }
  }
}

/// The actor of one walk with its stream, and an output that no other walk uses.
pub trait Scene: Sized {
  /// What a reader of the output and a consumer of the stream can see, as the contract of the model names it.
  type Seen: Fields + DeserializeOwned + fmt::Debug;

  fn new(streams: &Streams) -> Self;

  /// Takes the action of the model, and lasts until no actor has work left. A mutant changes what the walk expects,
  /// so the example gets the message of the rule that the mutant breaks.
  fn act(&mut self, action: &str, streams: &Streams) -> Result;

  fn seen(&self) -> Self::Seen;
}

pub struct SceneDriver<S> {
  // The scene goes first, so that its stream ends before the system.
  scene: Option<S>,
  streams: Streams,
  log: SharedLog,
}

impl<S> SceneDriver<S> {
  pub fn new(system: &str) -> Self {
    Self { scene: None, streams: Streams::new(system), log: SharedLog::default() }
  }

  pub fn log(&self) -> SharedLog {
    self.log.clone()
  }
}

impl<S: Scene> ReplayDriver for SceneDriver<S> {
  type State = Compared<S::Seen>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if !self.log.begin(action) {
      return Ok(());
    }
    if action == "init" {
      self.scene = Some(S::new(&self.streams));
      return Ok(());
    }
    let scene = self.scene.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    scene.act(action, &self.streams)
  }

  fn observe_state(&self) -> Result<Self::State> {
    let scene = self.scene.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(Compared::observed(scene.seen(), &self.log))
  }
}

impl<S: Scene> Driver for SceneDriver<S> {
  type State = Compared<S::Seen>;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state", "seen"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl<S: Scene> State<SceneDriver<S>> for Compared<S::Seen> {
  fn from_driver(driver: &SceneDriver<S>) -> Result<Self> {
    driver.observe_state()
  }
}

/// Lets `quint` play `walks`, the number of walks and the most steps of each, of `step` in `model`.
pub fn live_config(model: &str, step: &str, walks: (usize, usize)) -> Config<RunConfig> {
  Config {
    test_name: format!("{model} {step}"),
    gen_config: RunConfig {
      spec: format!("../crates/stream-typed/kernel/specs/impl/{model}.qnt"),
      main: None,
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(walks.0),
      max_steps: Some(walks.1),
      seed: "0x3711".to_owned(),
    },
  }
}
