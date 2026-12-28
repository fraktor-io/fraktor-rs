// SPDX-License-Identifier: Apache-2.0
//! `typed_event_subclass_links_contract.qnt` on real `SubclassLinks` (#431).
//!
//! Each step of a walk declares one link. The routes that the declaration adds, every route so far,
//! and `reaches` for every pair of classes must be those of the model. A negative control plays one
//! walk of the model with one rule broken, and names the declaration where the crate leaves it.

use std::{
  cell::RefCell,
  collections::BTreeSet,
  env, fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
};

use anyhow::{anyhow, bail, ensure, Result};
use fraktor_actor_typed_domain::eventstream::SubclassLinks;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, State, Step,
};
use serde::Deserialize;

const SPEC: &str = "../../crates/actor-typed/kernel/specs/interface/typed_event_subclass_links_contract.qnt";
const MAIN: &str = "typed_event_subclass_links";
const CLASSES: [i64; 4] = [0, 1, 2, 3];
const WALKS: usize = 40;
const STEPS: usize = 8;

/// One rule of the model, broken by one substitution, and the walk that shows it.
struct Mutant {
  name: &'static str,
  from: &'static str,
  to: &'static str,
  seed: &'static str,
}

/// Leaving out the routes out of `parent` loses `child -> grandparent`.
const SKIPS_ABOVE: Mutant =
  Mutant { name: "skips_above", from: "y == parent or (parent, y).in(rs)", to: "y == parent", seed: "0x431" };
/// Leaving out the routes into `child` loses `grandchild -> parent`.
const SKIPS_BELOW: Mutant =
  Mutant { name: "skips_below", from: "x == child or (x, child).in(rs)", to: "x == child", seed: "0x431" };
/// Keeping a route from a class to itself after a cycle.
const KEEPS_SELF_ROUTES: Mutant =
  Mutant { name: "keeps_self_routes", from: "p._1 != p._2 and not", to: "not", seed: "0x435" };
/// Dropping the equal-class case stops a class from reaching itself.
const DROPS_SELF_REACHES: Mutant =
  Mutant { name: "drops_self_reaches", from: "x == y or (x, y).in(rs)", to: "(x, y).in(rs)", seed: "0x431" };

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
struct Added {
  from: i64,
  to: i64,
  below: bool,
  above: bool,
}

const fn route(from: i64, to: i64, below: bool, above: bool) -> Added {
  Added { from, to, below, above }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(from = "SpecState")]
struct View {
  added: BTreeSet<Added>,
  routes: BTreeSet<(i64, i64)>,
  reachable: BTreeSet<(i64, i64)>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpecState {
  last_added: BTreeSet<Added>,
  routes: BTreeSet<(i64, i64)>,
  reachable: BTreeSet<(i64, i64)>,
}

thread_local! {
  /// The state of the model that the replay compared last, which its error gives as text only.
  static LAST_SPEC_STATE: RefCell<Option<View>> = const { RefCell::new(None) };
}

impl From<SpecState> for View {
  fn from(state: SpecState) -> Self {
    let view = Self { added: state.last_added, routes: state.routes, reachable: state.reachable };
    LAST_SPEC_STATE.with_borrow_mut(|last| *last = Some(view.clone()));
    view
  }
}

/// The link that a step declared, which `init` has none of, and what the crate showed after it.
type Log = Rc<RefCell<Vec<(Option<(i64, i64)>, View)>>>;

struct Links {
  links: SubclassLinks<i64>,
  view: View,
  log: Log,
}

impl Links {
  fn new(log: Log) -> Self {
    Self { links: SubclassLinks::new(), view: View::default(), log }
  }

  fn declare(&mut self, child: i64, parent: i64) -> Result<()> {
    self.view.added.clear();
    for route in self.links.declare(child, parent) {
      let (from, to) = (route.from(), route.to());
      ensure!(self.view.routes.insert((from, to)), "the route {from} -> {to} was added twice");
      self.view.added.insert(Added { from, to, below: route.continues_below(), above: route.continues_above() });
    }
    Ok(())
  }
}

fn class(step: &dyn StepView, name: &str) -> Result<i64> {
  let value = step.nondet_pick(name).ok_or_else(|| anyhow!("no class `{name}`"))?;
  Ok(i64::deserialize(value.clone())?)
}

impl ReplayDriver for Links {
  type State = View;

  fn step(&mut self, step: &dyn StepView) -> Result<()> {
    let link = match step.action_taken() {
      | "init" => {
        *self = Self::new(self.log.clone());
        None
      },
      | "step" => {
        let (child, parent) = (class(step, "child")?, class(step, "parent")?);
        self.declare(child, parent)?;
        Some((child, parent))
      },
      | other => bail!("unknown action `{other}`"),
    };
    let pairs = CLASSES.iter().flat_map(|from| CLASSES.map(|to| (*from, to)));
    self.view.reachable = pairs.filter(|(from, to)| self.links.reaches(*from, *to)).collect();
    self.log.borrow_mut().push((link, self.view.clone()));
    Ok(())
  }

  fn observe_state(&self) -> Result<View> {
    Ok(self.view.clone())
  }
}

impl State<Links> for View {
  fn from_driver(driver: &Links) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for Links {
  type State = View;

  fn step(&mut self, step: &Step) -> Result<()> {
    ReplayDriver::step(self, step)
  }
}

/// A copy of the model with one rule broken. It keeps the file name of the model, by which
/// `mbt-trace-evidence` finds the registered spec, and goes away with this value.
struct BrokenSpec {
  dir: PathBuf,
}

impl BrokenSpec {
  fn new(mutant: &Mutant) -> Self {
    let model = Path::new(env!("CARGO_MANIFEST_DIR")).join(SPEC);
    let source = fs::read_to_string(&model).expect("the model is readable");
    assert_eq!(source.matches(mutant.from).count(), 1, "{} replaces one place", mutant.name);
    let dir = env::temp_dir().join(format!("fraktor-subclass-links-{}-{}", process::id(), mutant.name));
    fs::create_dir(&dir).expect("a new directory for the broken model");
    let broken = Self { dir };
    fs::write(broken.path(), source.replacen(mutant.from, mutant.to, 1)).expect("the broken model is written");
    broken
  }

  fn path(&self) -> PathBuf {
    self.dir.join("typed_event_subclass_links_contract.qnt")
  }
}

impl Drop for BrokenSpec {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.dir));
  }
}

fn walks_config() -> Config<RunConfig> {
  Config {
    test_name: "random walks".to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: Some("init".to_string()),
      step: Some("step".to_string()),
      max_samples: Some(WALKS),
      max_steps: Some(STEPS),
      seed: "0x431".to_string(),
    },
  }
}

/// The one walk of the model with a broken rule.
fn broken_config(broken: &BrokenSpec, mutant: &Mutant) -> Config<RunConfig> {
  let mut config = walks_config();
  config.test_name = mutant.name.to_string();
  config.gen_config.spec = broken.path().to_str().expect("a UTF-8 path").to_string();
  config.gen_config.max_samples = Some(1);
  config.gen_config.seed = mutant.seed.to_string();
  config
}

fn follow_the_walks(mode: ReplayMode) -> Log {
  let log = Log::default();
  let driver = Links::new(log.clone());
  match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &walks_config(), driver),
    | ReplayMode::Live => run_test(driver, walks_config()),
  }
  .unwrap_or_else(|err| panic!("random walks: {err:#}"));
  log
}

fn links_follow_the_walks(mode: ReplayMode) {
  let log = follow_the_walks(mode);
  let log = log.borrow();
  assert_eq!(log.len(), WALKS * (STEPS + 1), "every walk must replay from its first state to its last");
  let saw = |what: &str, seen: &dyn Fn(i64, i64, &View) -> bool| {
    let found = log.iter().any(|(link, view)| link.is_some_and(|(child, parent)| seen(child, parent, view)));
    assert!(found, "the walks must see {what}");
  };
  saw("a route that continues on both sides", &|_, _, view| view.added.iter().any(|a| a.below && a.above));
  saw("a class declared below itself", &|child, parent, _| child == parent);
  saw("a link that adds nothing", &|child, parent, view| child != parent && view.added.is_empty());
  saw("a cycle", &|child, parent, view| child != parent && view.routes.contains(&(parent, child)));
}

/// Where the crate leaves the broken model: the links declared up to there, then the state of the
/// model and the state of the crate after the last of them.
///
/// The crate has to follow the unbroken model first, so that the broken rule is what it leaves.
fn departure(mutant: &Mutant, mode: ReplayMode) -> (Vec<(i64, i64)>, View, View) {
  follow_the_walks(mode);
  let log = Log::default();
  let driver = Links::new(log.clone());
  LAST_SPEC_STATE.with_borrow_mut(|last| *last = None);
  let replay = match mode {
    | ReplayMode::Cache => {
      let entry = format!("typed_event_subclass_links_contract/mutant/{}", mutant.name);
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, driver)
    },
    | ReplayMode::Live => {
      let broken = BrokenSpec::new(mutant);
      run_test(driver, broken_config(&broken, mutant))
    },
  };
  let text = format!("{:#}", replay.expect_err("the crate must not follow the broken model"));
  assert!(text.to_ascii_lowercase().contains("state invariant failed"), "{}: {text}", mutant.name);
  let model = LAST_SPEC_STATE.with_borrow_mut(Option::take).expect("a compared state");
  let log = log.borrow();
  let (_, crate_view) = log.last().expect("an observed state");
  (log.iter().filter_map(|(link, _)| *link).collect(), model, crate_view.clone())
}

fn skipping_routes_above_the_parent_diverges(mode: ReplayMode) {
  let (links, model, actual) = departure(&SKIPS_ABOVE, mode);
  assert_eq!(links, [(2, 3), (0, 2)]);
  assert_eq!(model.added, BTreeSet::from([route(0, 2, false, false)]));
  assert_eq!(actual.added, BTreeSet::from([route(0, 2, false, false), route(0, 3, false, true)]));
  assert_eq!(model.routes, BTreeSet::from([(0, 2), (2, 3)]));
  assert_eq!(actual.routes, BTreeSet::from([(0, 2), (0, 3), (2, 3)]));
}

fn skipping_routes_below_the_child_diverges(mode: ReplayMode) {
  let (links, model, actual) = departure(&SKIPS_BELOW, mode);
  assert_eq!(links, [(2, 3), (0, 2), (3, 3), (3, 1)]);
  assert_eq!(model.added, BTreeSet::from([route(3, 1, false, false)]));
  let added = [route(0, 1, true, false), route(2, 1, true, false), route(3, 1, false, false)];
  assert_eq!(actual.added, BTreeSet::from(added));
  assert_eq!(model.routes, BTreeSet::from([(0, 2), (0, 3), (2, 3), (3, 1)]));
  assert_eq!(actual.routes, BTreeSet::from([(0, 1), (0, 2), (0, 3), (2, 1), (2, 3), (3, 1)]));
}

fn keeping_self_routes_diverges(mode: ReplayMode) {
  let (links, model, actual) = departure(&KEEPS_SELF_ROUTES, mode);
  assert_eq!(links, [(3, 3), (3, 1), (1, 2), (2, 3)]);
  let added = [route(1, 3, true, false), route(2, 1, false, true), route(2, 3, false, false)];
  assert_eq!(actual.added, BTreeSet::from(added));
  let kept = [route(1, 1, true, true), route(2, 2, false, true), route(3, 3, true, false)];
  assert_eq!(model.added, added.into_iter().chain(kept).collect());
  let routes = [(1, 2), (1, 3), (2, 1), (2, 3), (3, 1), (3, 2)];
  assert_eq!(actual.routes, BTreeSet::from(routes));
  assert_eq!(model.routes, routes.into_iter().chain([(1, 1), (2, 2), (3, 3)]).collect());
}

fn dropping_self_reaches_diverges(mode: ReplayMode) {
  let (links, model, actual) = departure(&DROPS_SELF_REACHES, mode);
  assert_eq!(links, [], "the replay must stop at `init`");
  assert_eq!(model.reachable, BTreeSet::new());
  assert_eq!(actual.reachable, BTreeSet::from([(0, 0), (1, 1), (2, 2), (3, 3)]));
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

/// The cached walks need no `quint`, so an ordinary `cargo test` plays them as well.
#[test]
fn the_cached_walks_and_negative_controls_replay() {
  links_follow_the_walks(ReplayMode::Cache);
  skipping_routes_above_the_parent_diverges(ReplayMode::Cache);
  skipping_routes_below_the_child_diverges(ReplayMode::Cache);
  keeping_self_routes_diverges(ReplayMode::Cache);
  dropping_self_reaches_diverges(ReplayMode::Cache);
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn typed_event_subclass_links_follow_random_walks() {
  links_follow_the_walks(mode());
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn typed_event_subclass_links_rejects_skipping_routes_above_the_parent() {
  skipping_routes_above_the_parent_diverges(mode());
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn typed_event_subclass_links_rejects_skipping_routes_below_the_child() {
  skipping_routes_below_the_child_diverges(mode());
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn typed_event_subclass_links_rejects_keeping_self_routes() {
  keeping_self_routes_diverges(mode());
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn typed_event_subclass_links_rejects_dropping_self_reaches() {
  dropping_self_reaches_diverges(mode());
}
