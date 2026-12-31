// SPDX-License-Identifier: Apache-2.0

//! Replays the spec of the end of the listeners on a `TokioEdgeGateway` and a `TokioEdgeHub` with real sockets.
//!
//! The tasks of the actor run on a runtime whose only worker the walk keeps busy or lets go. A free address is one that
//! this test binds in the moment in which the watcher has heard of the end.

use std::{collections::BTreeSet, io, path::Path, result};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer, Serialize};
use tokio::runtime::Runtime;

use crate::{
  listener_scene::{ListenerOwner, ListenerScene},
  replay::{agreed_actions, assert_every_divergence, for_each_mutant, Divergence, LoggedDriver, SharedLog, SEED},
};

const MODEL: &str = "edge_listener_close_contract";
const SPEC: &str = "specs/interface/edge_listener_close_contract.qnt";
const SAMPLES: usize = 40;
/// Few steps, because each one tries to bind every address with a real socket.
const STEPS: usize = 12;

/// What the devices and the next owner of the addresses can see, named as in the spec.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
struct Observed {
  served: usize,
  turned_away: usize,
  free: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Modelled {
  served: usize,
  turned_away: usize,
  free: usize,
}

#[derive(Deserialize)]
struct Variables {
  state: Modelled,
}

impl<'de> Deserialize<'de> for Observed {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    let Modelled { served, turned_away, free } = Variables::deserialize(deserializer)?.state;
    Ok(Self { served, turned_away, free })
  }
}

struct CloseDriver {
  scene: Option<ListenerScene>,
  observed: Observed,
  runtime: Runtime,
}

impl CloseDriver {
  fn new() -> Self {
    Self { scene: None, observed: Observed::default(), runtime: Runtime::new().expect("a runtime") }
  }

  fn end_scene(&mut self) {
    if let Some(scene) = self.scene.take() {
      self.runtime.block_on(scene.shutdown());
    }
  }
}

impl Drop for CloseDriver {
  fn drop(&mut self) {
    self.end_scene();
  }
}

/// Does what `step` stands for, and returns the number of free addresses. A mutant expects another answer to the same
/// action.
async fn act(scene: &mut ListenerScene, step: &dyn StepView) -> Result<usize> {
  match step.action_taken() {
    | "greet" => {
      let pick = step.nondet_pick("door").ok_or_else(|| io::Error::other("the step picks no `door`"))?;
      scene.greet(usize::deserialize(pick.clone())?).await;
    },
    | "mutantGreetWaitsAfterStop" => scene.greet(0).await,
    | "hold" => scene.hold_workers().await,
    | "release" | "mutantReleaseForgetsTheWaiting" => scene.release_workers().await,
    | "restart" | "mutantRestartCloses" => scene.restart_owner().await,
    | "stop" | "mutantStopHoldsTheAddresses" | "mutantStopClosesOneListener" | "mutantStopKeepsTheWaiting" => {
      scene.stop_owner().await;
      let free = scene.free_addresses();
      // A listener that is still open would keep the devices waiting. The number of free addresses tells.
      if free == scene.addresses() {
        scene.hear_answers().await;
      }
      return Ok(free);
    },
    | "startAgain" => scene.start_again().await,
    | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
  }
  Ok(scene.free_addresses())
}

impl ReplayDriver for CloseDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let owner = match step.action_taken() {
      | "initGateway" => Some(ListenerOwner::Gateway),
      | "initHub" => Some(ListenerOwner::Hub),
      | _ => None,
    };
    if let Some(owner) = owner {
      self.end_scene();
      self.scene = Some(self.runtime.block_on(ListenerScene::start(owner)));
    }
    let scene = self.scene.as_mut().ok_or_else(|| io::Error::other("no actor listens"))?;
    let free = if owner.is_some() { scene.free_addresses() } else { self.runtime.block_on(act(scene, step))? };
    self.observed = Observed { served: scene.served(), turned_away: scene.turned_away(), free };
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(self.observed.clone())
  }
}

impl Driver for CloseDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<CloseDriver> for Observed {
  fn from_driver(driver: &CloseDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Replays the walks that begin with `init` and go on with `step`.
fn replay(mode: ReplayMode, init: &str, step: &str) -> (Result<()>, SharedLog) {
  let log = SharedLog::default();
  let driver = LoggedDriver::over_every_walk(CloseDriver::new(), &log);
  let outcome = match mode {
    | ReplayMode::Cache => {
      let entry = format!("{MODEL}/{init}_{step}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("{MODEL} {init} {step}"),
        gen_config: RunConfig {
          spec: SPEC.to_string(),
          main: Some(MODEL.to_string()),
          init: Some(init.to_string()),
          step: Some(step.to_string()),
          max_samples: Some(SAMPLES),
          max_steps: Some(STEPS),
          seed: SEED.to_string(),
        },
      };
      run_test(driver, config)
    },
  };
  (outcome, log)
}

fn check_the_end_of_the_listeners(mode: ReplayMode) {
  for init in ["initGateway", "initHub"] {
    let (outcome, log) = replay(mode, init, "step");
    let actions = ["greet", "hold", init, "release", "restart", "startAgain", "stop"];
    let actions: BTreeSet<String> = actions.map(str::to_owned).into();
    assert_eq!(agreed_actions(outcome, log), actions);
  }
}

/// Every walk below breaks one rule, and must first disagree where the broken rule shows.
fn check_that_each_mutant_is_rejected(mode: ReplayMode) {
  let expected = [
    // The actor before #3902: the model frees the address only once a worker drops the task.
    ("initGateway", "StopHoldsTheAddresses", "free"),
    ("initHub", "StopHoldsTheAddresses", "free"),
    // The model leaves the second listener of a hub open.
    ("initHub", "StopClosesOneListener", "free"),
    // The model leaves a device without an answer when the actor stops.
    ("initGateway", "StopKeepsTheWaiting", "turned_away"),
    // The model closes the listeners when the actor is restarted.
    ("initHub", "RestartCloses", "free"),
    // The model never accepts the device that has connected while the workers were busy.
    ("initGateway", "ReleaseForgetsTheWaiting", "served"),
    // The model leaves a device without an answer after the end of the actor.
    ("initGateway", "GreetWaitsAfterStop", "turned_away"),
  ];
  for_each_mutant(&expected, |(init, mutant, field)| {
    let (outcome, log) = replay(mode, init, &format!("mutantStep{mutant}"));
    let allowed = [Divergence::new(&format!("mutant{mutant}"), &[field])];
    assert_every_divergence(mutant, outcome, log, &allowed);
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_listeners_end_as_the_spec_says() {
  check_the_end_of_the_listeners(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn listener_close_rejects_each_mutant() {
  check_that_each_mutant_is_rejected(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
fn the_listeners_end_as_the_cached_walks_say() {
  check_the_end_of_the_listeners(ReplayMode::Cache);
}

#[test]
fn listener_close_rejects_each_cached_mutant() {
  check_that_each_mutant_is_rejected(ReplayMode::Cache);
}
