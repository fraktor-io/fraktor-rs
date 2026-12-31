// SPDX-License-Identifier: Apache-2.0

//! Replays the spec of a listener that fails on a `TokioEdgeGateway` with a real socket.
//!
//! The failures come from the `accept` function of this test program, so the gateway, its listener task, and Tokio
//! run as they are. The steps of time jump over the clock of the runtime, which otherwise stands still.

use std::{collections::BTreeSet, io, path::Path, result, time::Duration};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer, Serialize};
use tokio::runtime::{Builder, Runtime};

use crate::{
  accept_faults::Fault,
  accept_scene::{AcceptScene, Owner},
  replay::{agreed_actions, assert_every_divergence, for_each_mutant, Divergence, LoggedDriver, SharedLog, SEED},
};

const MODEL: &str = "edge_accept_failure_contract";
const SPEC: &str = "specs/interface/edge_accept_failure_contract.qnt";
const SAMPLES: usize = 30;
const STEPS: usize = 20;
/// Step of time. A rest of 100 ms ends within the second one.
const TICK: Duration = Duration::from_millis(60);

/// What one step of the spec brings, as the devices, the log, and the operating system see it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct Observed {
  running: bool,
  accepted: usize,
  failed: usize,
  reports: usize,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Gateway {
  Listening,
  Resting,
  Stopped,
}

/// State of the spec. What nobody can see is left out: a rest shows itself in the steps after it.
#[derive(Deserialize)]
struct Modelled {
  gateway: Gateway,
  accepted: usize,
  failed: usize,
  reports: usize,
}

#[derive(Deserialize)]
struct Variables {
  state: Modelled,
}

impl<'de> Deserialize<'de> for Observed {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    let Modelled { gateway, accepted, failed, reports } = Variables::deserialize(deserializer)?.state;
    Ok(Self { running: gateway != Gateway::Stopped, accepted, failed, reports })
  }
}

struct AcceptDriver {
  scene: Option<AcceptScene>,
  observed: Observed,
  runtime: Runtime,
}

impl AcceptDriver {
  fn new() -> Self {
    let runtime = Builder::new_current_thread().enable_all().build().expect("a runtime");
    Self { scene: None, observed: Observed { running: false, accepted: 0, failed: 0, reports: 0 }, runtime }
  }

  fn end_scene(&mut self) {
    if let Some(scene) = self.scene.take() {
      self.runtime.block_on(scene.shutdown());
    }
  }
}

impl Drop for AcceptDriver {
  fn drop(&mut self) {
    self.end_scene();
  }
}

/// Does what `action` stands for. A mutant expects another answer to the same action.
async fn act(scene: &mut AcceptScene, action: &str) -> Result {
  match action {
    | "connect"
    | "mutantConnectSpins"
    | "mutantConnectUnreported"
    | "mutantConnectRestsAfterAbort"
    | "mutantConnectReportsAbort" => scene.connect().await,
    | "greet" | "mutantGreetEndsRest" => scene.greet().await,
    | "exhaust" => scene.set_fault(Some(Fault::Exhausted)),
    | "recover" => scene.set_fault(None),
    | "abortNext" => scene.set_fault(Some(Fault::NextAborts)),
    | "timePasses" | "mutantTimeEndsRestEarly" | "mutantTimeRestsOn" | "mutantTimeTriesAfterStop" => {
      scene.pass(TICK).await;
    },
    | "stop" => scene.stop_owner().await,
    | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
  }
  Ok(())
}

impl ReplayDriver for AcceptDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "init" {
      self.end_scene();
      self.scene = Some(self.runtime.block_on(AcceptScene::start(Owner::Gateway)));
    } else {
      let scene = self.scene.as_mut().ok_or_else(|| io::Error::other("no gateway runs"))?;
      self.runtime.block_on(act(scene, step.action_taken()))?;
    }
    let scene = self.scene.as_mut().ok_or_else(|| io::Error::other("no gateway runs"))?;
    let outcome = self.runtime.block_on(scene.outcome());
    self.observed = Observed {
      running: scene.is_running(),
      accepted: outcome.tries.accepted,
      failed: outcome.tries.failed,
      reports: outcome.reports.len(),
    };
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(self.observed.clone())
  }
}

impl Driver for AcceptDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<AcceptDriver> for Observed {
  fn from_driver(driver: &AcceptDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Replays the walks of the action `step` of the spec using `FRAKTOR_MBT_MODE`.
fn replay(step: &str) -> (Result<()>, SharedLog) {
  let log = SharedLog::default();
  let driver = LoggedDriver::over_every_walk(AcceptDriver::new(), &log);
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry = format!("{MODEL}/{step}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("{MODEL} {step}"),
        gen_config: RunConfig {
          spec: SPEC.to_string(),
          main: Some(MODEL.to_string()),
          init: None,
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

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_listener_that_fails_is_handled_as_the_spec_says() {
  let taken: BTreeSet<String> = ["runningStep", "endingStep"]
    .into_iter()
    .flat_map(|step| {
      let (outcome, log) = replay(step);
      agreed_actions(outcome, log)
    })
    .collect();
  let actions = ["abortNext", "connect", "exhaust", "greet", "init", "recover", "stop", "timePasses"];
  assert_eq!(taken, actions.map(str::to_owned).into());
}

/// Every walk below breaks one rule of a listener that fails, and must first disagree where the broken rule shows.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn accept_failure_rejects_each_mutant() {
  let expected: [(&str, &[&str]); 8] = [
    // The gateway before #3833: the model tries again at once and tells nobody.
    ("ConnectSpins", &["failed", "reports"]),
    // The model rests, but drops the error.
    ("ConnectUnreported", &["reports"]),
    // The model rests although only one device has given up.
    ("ConnectRestsAfterAbort", &["accepted"]),
    // The model takes a device that has given up for a failure of the listener.
    ("ConnectReportsAbort", &["reports"]),
    // The model tries again when another device greets in a rest.
    ("GreetEndsRest", &["failed", "reports"]),
    // The model rests for half the time only.
    ("TimeEndsRestEarly", &["failed", "reports"]),
    // The model never accepts again, although the listener has recovered.
    ("TimeRestsOn", &["accepted"]),
    // The model does not end its rest with the gateway.
    ("TimeTriesAfterStop", &["failed", "reports"]),
  ];
  for_each_mutant(&expected, |(mutant, fields)| {
    let (outcome, log) = replay(&format!("mutantStep{mutant}"));
    let allowed = [Divergence::new(&format!("mutant{mutant}"), fields)];
    assert_every_divergence(mutant, outcome, log, &allowed);
  });
}
