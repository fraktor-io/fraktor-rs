// SPDX-License-Identifier: Apache-2.0

//! Replays `crates/coordination/domain/specs/impl/coordination_lease_example_impl.qnt` on the leases and
//! the coordinator of the `coordination_lease_lifecycle` example.

mod support {
  mod replay_log;
  pub(super) use replay_log::{differences_after, Compared, Differences, Fields, SharedLog};
}

use std::{
  collections::BTreeSet,
  io, mem,
  path::Path,
  result::Result as StdResult,
  sync::{Arc, Mutex, Weak},
  thread,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::{configuration::LoggingSettings, ActorSystem},
  logging::LogLevel,
  setup::ActorSystemSetup,
};
use fraktor_coordination::lease::{provider::LeaseProvider, Lease, LeaseError, LeaseFuture, LeaseLostCallback};
use fraktor_examples::coordination_lease::{block_on, setup, LeaseCoordinator, CONFIG_PATH};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

use support::{differences_after, Compared, Differences, Fields, SharedLog};

const LEASE_NAME: &str = "shard-1";
const OWNERS: [&str; 2] = ["Owner1", "Owner2"];
const LOSS: &str = "cut off";

/// What a `LeaseLostCallback` points to.
type LostCallback = dyn Fn(Option<LeaseError>) + Send + Sync;

/// Number of walks, and the most steps of each.
const WALKS: (usize, usize) = (80, 12);
const MUTANT_WALKS: (usize, usize) = (40, 6);

#[derive(Deserialize)]
struct Tag {
  tag: String,
}

fn tag<'de, D: Deserializer<'de>>(deserializer: D) -> StdResult<String, D::Error> {
  Tag::deserialize(deserializer).map(|value| value.tag)
}

/// How the last step ended, as the contract of the model names it.
#[derive(Debug, Deserialize)]
struct Seen {
  #[serde(deserialize_with = "tag")]
  answer: String,
  #[serde(deserialize_with = "tag")]
  called: String,
}

/// The entry of the lease at the coordinator, and how the last step ended.
#[derive(Debug, Deserialize)]
struct Entry {
  #[serde(deserialize_with = "tag")]
  holder: String,
  #[serde(deserialize_with = "tag")]
  kept: String,
  seen: Seen,
}

impl Fields for Entry {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("holder", self.holder.clone()),
      ("kept", self.kept.clone()),
      ("answer", self.seen.answer.clone()),
      ("called", self.seen.called.clone()),
    ]
  }
}

/// Joins the names of callbacks. The model never has more than one, so two of them differ from it.
fn joined(names: &[&str]) -> String {
  if names.is_empty() {
    "NoCallback".to_owned()
  } else {
    names.join("+")
  }
}

struct Scene {
  _system: ActorSystem,
  coordinator: LeaseCoordinator,
  leases: [Arc<dyn Lease>; 2],
  /// Every callback that an owner has passed. The coordinator alone keeps them alive.
  passed: Vec<(&'static str, Weak<LostCallback>)>,
  /// The callbacks that the current step has called.
  called: Arc<Mutex<Vec<&'static str>>>,
  answer: &'static str,
}

impl Scene {
  fn new() -> Result<Self> {
    let coordinator = LeaseCoordinator::default();
    let setup = ActorSystemSetup::empty()
      .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
      .with_setup(setup(&coordinator));
    let system = ActorSystem::with_setup("CoordinationLeaseReplay", Arc::new(ChannelBoundary::new()), setup);
    let provider = LeaseProvider::get(&system.downgrade()).map_err(io::Error::other)?;
    let lease = |owner| provider.get_lease(LEASE_NAME, CONFIG_PATH, owner).map_err(io::Error::other);
    let leases = [lease(OWNERS[0])?, lease(OWNERS[1])?];
    Ok(Self { _system: system, coordinator, leases, passed: Vec::new(), called: Arc::default(), answer: "NotAsked" })
  }

  /// A mutant changes what the walk expects. The example gets the call of the rule that it breaks.
  fn act(&mut self, action: &str, step: &dyn StepView) -> Result {
    self.take_called()?;
    match action {
      | "acquire" => self.acquire(owner(step)?, None, waits(step)?),
      | "acquireWithCallback" => self.acquire(owner(step)?, Some(callback(step)?), waits(step)?),
      | "release" => self.release(owner(step)?, waits(step)?),
      | "revoke" | "mutantSilentLoss" | "mutantLossKeepsHolder" => self.revoke(),
      | "mutantStealsLease" => self.acquire(1, None, true),
      | "mutantKeepsOldCallback" => self.acquire(0, Some("CallbackB"), true),
      | "mutantForeignRelease" => self.release(1, true),
      | "mutantReleaseKeepsCallback" => self.release(0, true),
      | "mutantWaitsForPoll" => self.acquire(0, None, false),
      | other => Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
  }

  fn acquire(&mut self, owner: usize, callback: Option<&'static str>, waits: bool) -> Result {
    let future = match callback {
      | Some(name) => {
        let lease_lost = self.lease_lost(name);
        self.leases[owner].acquire_with_callback(lease_lost)
      },
      | None => self.leases[owner].acquire(),
    };
    self.end(future, waits, ["Refused", "Granted"])
  }

  fn release(&mut self, owner: usize, waits: bool) -> Result {
    let future = self.leases[owner].release();
    self.end(future, waits, ["NotReleased", "Released"])
  }

  fn revoke(&mut self) -> Result {
    let held = self.coordinator.revoke(LEASE_NAME, LeaseError::Failed(LOSS.to_owned())).map_err(io::Error::other)?;
    self.answer = if held { "Lost" } else { "NobodyLost" };
    Ok(())
  }

  /// Waits for the answer, which is one of `answers`, or drops the future without a poll.
  fn end(&mut self, future: LeaseFuture, waits: bool, answers: [&'static str; 2]) -> Result {
    self.answer = if waits { answers[usize::from(block_on(future).map_err(io::Error::other)?)] } else { "Unread" };
    Ok(())
  }

  /// Makes the callback `name`, which notes that it has been called with the reason of the loss.
  fn lease_lost(&mut self, name: &'static str) -> LeaseLostCallback {
    let called = Arc::clone(&self.called);
    let callback: LeaseLostCallback = Arc::new(move |reason| {
      let is_loss = reason.is_some_and(|reason| reason.to_string() == LOSS);
      called.lock().expect("the calls").push(if is_loss { name } else { "WrongReason" });
    });
    self.passed.push((name, Arc::downgrade(&callback)));
    callback
  }

  fn take_called(&self) -> io::Result<Vec<&'static str>> {
    let mut called = self.called.lock().map_err(|_| io::Error::other("a callback panicked"))?;
    Ok(mem::take(&mut called))
  }

  /// The holder that the coordinator names, which each lease has to confirm.
  fn holder(&self) -> io::Result<String> {
    let holder = self.coordinator.holder(LEASE_NAME);
    for (lease, owner) in self.leases.iter().zip(OWNERS) {
      if lease.check_lease() != (holder.as_deref() == Some(owner)) {
        return Err(io::Error::other(format!("`check_lease` of {owner} contradicts the holder {holder:?}")));
      }
    }
    Ok(holder.unwrap_or_else(|| "Nobody".to_owned()))
  }

  fn entry(&self) -> io::Result<Entry> {
    let alive = self.passed.iter().filter(|(_, callback)| callback.strong_count() > 0);
    let kept: Vec<_> = alive.map(|(name, _)| *name).collect();
    let called = self.called.lock().map_err(|_| io::Error::other("a callback panicked"))?;
    Ok(Entry {
      holder: self.holder()?,
      kept: joined(&kept),
      seen: Seen { answer: self.answer.to_owned(), called: joined(&called) },
    })
  }
}

fn pick<T: for<'de> Deserialize<'de>>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

fn owner(step: &dyn StepView) -> Result<usize> {
  let Tag { tag } = pick(step, "owner")?;
  let owner = OWNERS.iter().position(|owner| *owner == tag);
  Ok(owner.ok_or_else(|| io::Error::other(format!("the driver does not know the owner `{tag}`")))?)
}

fn callback(step: &dyn StepView) -> Result<&'static str> {
  let Tag { tag } = pick(step, "callback")?;
  let callback = ["CallbackA", "CallbackB"].into_iter().find(|callback| *callback == tag);
  Ok(callback.ok_or_else(|| io::Error::other(format!("the driver does not know the callback `{tag}`")))?)
}

fn waits(step: &dyn StepView) -> Result<bool> {
  pick(step, "waits")
}

#[derive(Default)]
struct LeaseDriver {
  scene: Option<Scene>,
  log: SharedLog,
}

impl ReplayDriver for LeaseDriver {
  type State = Compared<Entry>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if !self.log.begin(action) {
      return Ok(());
    }
    if action == "init" {
      self.scene = Some(Scene::new()?);
      return Ok(());
    }
    self.scene.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?.act(action, step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    let scene = self.scene.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(Compared::observed(scene.entry()?, &self.log))
  }
}

impl Driver for LeaseDriver {
  type State = Compared<Entry>;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<LeaseDriver> for Compared<Entry> {
  fn from_driver(driver: &LeaseDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Plays `walks` of `step`. Returns the actions they took and where they left the model.
fn replay(step: &str, walks: (usize, usize)) -> (BTreeSet<String>, Differences) {
  let driver = LeaseDriver::default();
  let log = driver.log.clone();
  let played = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry = format!("coordination_lease_example_impl/{step}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("coordination_lease {step}"),
        gen_config: RunConfig {
          spec: "../crates/coordination/domain/specs/impl/coordination_lease_example_impl.qnt".to_owned(),
          main: None,
          init: None,
          step: Some(step.to_owned()),
          max_samples: Some(walks.0),
          max_steps: Some(walks.1),
          seed: "0x3433".to_owned(),
        },
      };
      run_test(driver, config)
    },
  };
  played.unwrap_or_else(|error| panic!("`{step}` stopped the replay: {error:#}"));
  log.into_outcome()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_leases_follow_the_model() {
  let (actions, differences) = replay("step", WALKS);
  assert_eq!(differences, Differences::new(), "the example leaves the model");
  let every_action = ["init", "acquire", "acquireWithCallback", "release", "revoke"];
  assert_eq!(actions, every_action.map(String::from).into());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_example_rejects_each_mutant() {
  type Fault = (&'static str, &'static [(&'static str, &'static str, &'static str)]);

  // The fields that differ, with the value in the broken model and the value in the example.
  let faults: [Fault; 7] = [
    ("mutantStealsLease", &[("holder", "Owner2", "Owner1"), ("answer", "Granted", "Refused")]),
    ("mutantKeepsOldCallback", &[("kept", "CallbackA", "CallbackB")]),
    ("mutantForeignRelease", &[("holder", "Nobody", "Owner1")]),
    ("mutantReleaseKeepsCallback", &[("kept", "CallbackA", "NoCallback")]),
    ("mutantSilentLoss", &[("called", "NoCallback", "CallbackA")]),
    ("mutantLossKeepsHolder", &[("holder", "Owner1", "Nobody")]),
    ("mutantWaitsForPoll", &[("holder", "Nobody", "Owner1")]),
  ];
  thread::scope(|scope| {
    for (mutant, fields) in faults {
      scope.spawn(move || {
        let (_, differences) = replay(&format!("{mutant}Step"), MUTANT_WALKS);
        assert_eq!(differences, differences_after(mutant, fields), "`{mutant}` shows another fault");
      });
    }
  });
}
