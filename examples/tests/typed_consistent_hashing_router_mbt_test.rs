// SPDX-License-Identifier: Apache-2.0

//! Replays `crates/actor-typed/kernel/specs/boundary/typed_consistent_hashing_cache_example_boundary.qnt` on
//! the pool `cache_pool` of the `typed_consistent_hashing_router` example.

mod support {
  mod replay_log;
  pub(super) use replay_log::{differences_after, Compared, Differences, Fields, SharedLog};
}

use std::{
  collections::{BTreeMap, BTreeSet},
  io,
  path::Path,
  result::Result as StdResult,
  thread,
};

use fraktor_actor_kernel::kernel::actor::{
  actor_system::configuration::LoggingSettings, logging::LogLevel, setup::ActorSystemSetup,
};
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::typed_consistent_hashing_router::{cache_pool, CacheCommand, Cached};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

use support::{differences_after, Compared, Differences, Fields, SharedLog};

const MODEL: &str = "typed_consistent_hashing_cache_example_boundary";
const POOL_SIZE: usize = 10;

/// Number of walks, and the most steps of each.
const WALKS: (usize, usize) = (100, 12);
const MUTANT_WALKS: (usize, usize) = (40, 6);

#[derive(Deserialize)]
struct Tag {
  tag: String,
}

fn tag<'de, D: Deserializer<'de>>(deserializer: D) -> StdResult<String, D::Error> {
  Tag::deserialize(deserializer).map(|value| value.tag)
}

/// What the cache has for each key of the model.
#[derive(Debug, Deserialize)]
struct Slots {
  #[serde(deserialize_with = "tag")]
  a: String,
  #[serde(deserialize_with = "tag")]
  b: String,
  #[serde(deserialize_with = "tag")]
  c: String,
}

#[derive(Debug, Deserialize)]
struct Seen {
  #[serde(deserialize_with = "tag")]
  answer: String,
}

/// The content of the cache, and the answer to the last step.
#[derive(Debug, Deserialize)]
struct Entries {
  cache: Slots,
  seen: Seen,
}

impl Fields for Entries {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let Slots { a, b, c } = &self.cache;
    vec![("a", a.clone()), ("b", b.clone()), ("c", c.clone()), ("answer", self.seen.answer.clone())]
  }
}

/// The value of an entry, as the model names it.
fn slot(value: Option<&str>) -> String {
  match value {
    | None => "Empty".into(),
    | Some("ONE") => "One".into(),
    | Some("TWO") => "Two".into(),
    | Some(other) => format!("the value `{other}`"),
  }
}

fn failure(message: impl Into<String>) -> io::Error {
  io::Error::other(message.into())
}

/// A key, and the routee that it belongs to.
struct Key {
  name: String,
  routee: String,
}

/// The pool of a walk, with a probe that no other walk uses.
struct Scene {
  cache: ActorRef<CacheCommand>,
  probe: TestProbe<Cached>,
  keys: BTreeMap<&'static str, Key>,
  answer: String,
}

impl Scene {
  fn new(kit: &ActorTestKit) -> Result<Self> {
    let mut scene = Self {
      cache: kit.spawn(cache_pool(POOL_SIZE)),
      probe: kit.create_test_probe(),
      keys: BTreeMap::new(),
      answer: "NotAsked".into(),
    };
    scene.keys = scene.find_keys()?;
    Ok(scene)
  }

  /// Finds two keys of one routee for `KeyA` and `KeyB`, and a key of another routee for `KeyC`.
  fn find_keys(&self) -> Result<BTreeMap<&'static str, Key>> {
    let mut alone = BTreeMap::new();
    let mut pair = None;
    for name in (0..100).map(|index| format!("key-{index}")) {
      let routee = self.ask(&name).routee;
      match alone.remove(&routee) {
        | Some(first) if pair.is_none() => pair = Some((first, name, routee)),
        | _ => {
          alone.insert(routee, name);
        },
      }
      if let Some((_, _, home)) = &pair {
        alone.remove(home);
        if !alone.is_empty() {
          break;
        }
      }
    }
    let ((first, second, home), (routee, other)) =
      pair.zip(alone.pop_first()).ok_or_else(|| failure("the keys do not reach two routees"))?;
    Ok(BTreeMap::from([
      ("KeyA", Key { name: first, routee: home.clone() }),
      ("KeyB", Key { name: second, routee: home }),
      ("KeyC", Key { name: other, routee }),
    ]))
  }

  fn ask(&self, name: &str) -> Cached {
    self.cache.tell(CacheCommand::Get { key: name.to_owned(), reply_to: self.probe.actor_ref().clone() });
    self.probe.receive_message()
  }

  fn key(&self, key: &str) -> Result<&Key> {
    Ok(self.keys.get(key).ok_or_else(|| failure(format!("the model has no key `{key}`")))?)
  }

  /// Sends `Get`, which has to reach the routee of the key.
  fn get(&self, key: &str) -> Result<String> {
    let Key { name, routee } = self.key(key)?;
    let cached = self.ask(name);
    if &cached.routee != routee {
      return Err(failure(format!("`{key}` belongs to `{routee}`, and `{}` answers", cached.routee)).into());
    }
    Ok(slot(cached.value.as_deref()))
  }

  fn store(&self, key: &str, value: &str) -> Result {
    let key = self.key(key)?.name.clone();
    self.cache.tell(CacheCommand::Entry { key, value: value.to_uppercase() });
    Ok(())
  }

  fn evict(&self, key: &str) -> Result {
    let key = self.key(key)?.name.clone();
    self.cache.tell(CacheCommand::Evict { key });
    Ok(())
  }

  fn look_up(&mut self, key: &str) -> Result {
    self.answer = match self.get(key)?.as_str() {
      | "Empty" => "Missing".into(),
      | found => format!("Found{found}"),
    };
    Ok(())
  }

  /// A mutant changes what the walk expects. The pool gets the command of the rule that it breaks.
  fn act(&mut self, action: &str, step: &dyn StepView) -> Result {
    "NotAsked".clone_into(&mut self.answer);
    match action {
      | "insert" | "replace" => self.store(&picked(step, "key")?, &picked(step, "value")?),
      | "storeOneAtA" | "mutantInsertIsLost" | "mutantInsertDropsNeighbour" => self.store("KeyA", "One"),
      | "storeOneAtB" => self.store("KeyB", "One"),
      | "mutantReplaceKeepsOld" => self.store("KeyA", "Two"),
      | "lookup" => self.look_up(&picked(step, "key")?),
      | "mutantLookupMisses" | "mutantLookupRemoves" => self.look_up("KeyA"),
      | "evict" => self.evict(&picked(step, "key")?),
      | "mutantEvictKeepsEntry" | "mutantEvictClearsRoutee" => self.evict("KeyA"),
      | "idle" => Ok(()),
      | other => Err(failure(format!("the driver does not know the action `{other}`")).into()),
    }
  }

  /// Reads every key. A routee answers after it has handled the command of the step.
  fn entries(&self) -> Result<Entries> {
    let cache = Slots { a: self.get("KeyA")?, b: self.get("KeyB")?, c: self.get("KeyC")? };
    Ok(Entries { cache, seen: Seen { answer: self.answer.clone() } })
  }
}

/// The variant that the step picks for `name`.
fn picked(step: &dyn StepView, name: &str) -> Result<String> {
  let value = step.nondet_pick(name).ok_or_else(|| failure(format!("the step picks no `{name}`")))?;
  Ok(Tag::deserialize(value.clone())?.tag)
}

struct CacheDriver {
  kit: ActorTestKit,
  scene: Option<Scene>,
  log: SharedLog,
}

impl CacheDriver {
  fn new() -> Self {
    let quiet = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
    let kit = ActorTestKit::with_setup("TypedCachePoolReplay", quiet);
    Self { kit, scene: None, log: SharedLog::default() }
  }
}

impl Drop for CacheDriver {
  fn drop(&mut self) {
    if !thread::panicking() {
      self.kit.shutdown_test_kit();
    }
  }
}

impl ReplayDriver for CacheDriver {
  type State = Compared<Entries>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if !self.log.begin(action) {
      return Ok(());
    }
    if action == "init" {
      self.scene = Some(Scene::new(&self.kit)?);
      return Ok(());
    }
    self.scene.as_mut().ok_or_else(|| failure("a walk starts with `init`"))?.act(action, step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    let scene = self.scene.as_ref().ok_or_else(|| failure("a walk starts with `init`"))?;
    Ok(Compared::observed(scene.entries()?, &self.log))
  }
}

impl Driver for CacheDriver {
  type State = Compared<Entries>;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<CacheDriver> for Compared<Entries> {
  fn from_driver(driver: &CacheDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Plays `walks` of `step`. Returns the actions they took and where they left the model.
fn replay(step: &str, walks: (usize, usize)) -> (BTreeSet<String>, Differences) {
  let driver = CacheDriver::new();
  let log = driver.log.clone();
  let played = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &format!("{MODEL}/{step}"), driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("{MODEL} {step}"),
        gen_config: RunConfig {
          spec: format!("../crates/actor-typed/kernel/specs/boundary/{MODEL}.qnt"),
          main: None,
          init: None,
          step: Some(step.to_owned()),
          max_samples: Some(walks.0),
          max_steps: Some(walks.1),
          seed: "0x3610".to_owned(),
        },
      };
      run_test(driver, config)
    },
  };
  played.unwrap_or_else(|error| panic!("`{step}` stopped the replay: {error:#}"));
  log.into_outcome()
}

/// Expects the cache to leave the broken model right after `mutant`, in exactly `field`, which has the value
/// `model` in the model and `real` in the example.
fn assert_rejected(mutant: &str, field: &'static str, model: &str, real: &str) {
  let (_, differences) = replay(&format!("{mutant}Step"), MUTANT_WALKS);
  assert_eq!(differences, differences_after(mutant, &[(field, model, real)]), "`{mutant}` shows another fault");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_cache_follows_the_model() {
  let (actions, differences) = replay("step", WALKS);
  assert_eq!(differences, Differences::new(), "the example leaves the model");
  assert_eq!(actions, ["init", "insert", "replace", "lookup", "evict", "idle"].map(String::from).into());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_cache_rejects_each_mutant() {
  assert_rejected("mutantInsertIsLost", "a", "Empty", "One");
  assert_rejected("mutantInsertDropsNeighbour", "b", "Empty", "One");
  assert_rejected("mutantReplaceKeepsOld", "a", "One", "Two");
  assert_rejected("mutantEvictKeepsEntry", "a", "One", "Empty");
  assert_rejected("mutantEvictClearsRoutee", "b", "Empty", "One");
  assert_rejected("mutantLookupMisses", "answer", "Missing", "FoundOne");
  assert_rejected("mutantLookupRemoves", "a", "Empty", "One");
}
