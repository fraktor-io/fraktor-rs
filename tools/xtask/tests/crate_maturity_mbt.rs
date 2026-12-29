// SPDX-License-Identifier: Apache-2.0
//! Replay the published maturity rubric against the classifier used by the matrix.

use std::{cell::RefCell, collections::BTreeSet, path::Path, rc::Rc};

use crate_boundary_domain::maturity::{classify, Coverage, Layers};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

#[path = "spec_kind/itf_cache_replay.rs"]
#[expect(dead_code, reason = "this replay has no text or boolean inputs")]
mod itf_cache_replay;
use itf_cache_replay::{json_u32, replay_cached_entry, ReplayMode};

const MAIN: &str = "crate_maturity_boundary";
const SPEC: &str = "specs/boundary/crate_maturity_boundary.qnt";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Tag {
  tag: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Facts {
  layers: Tag,
  green: u32,
  counted: u32,
  examples: u32,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Row {
  facts: Facts,
  level: Tag,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct View {
  seen: Row,
}

#[derive(Clone, Default)]
struct Replay {
  calls: Rc<RefCell<Vec<(String, View)>>>,
}

impl Replay {
  fn observe(&self, action: &str, facts: Facts) -> View {
    let layers = match facts.layers.tag.as_str() {
      | "OnlyDomain" => Layers::DomainOnly,
      | "Partial" => Layers::Partial,
      | "Bundled" => Layers::Bundled,
      | other => panic!("unknown layers {other}"),
    };
    let level = classify(layers, Coverage { green: facts.green, counted: facts.counted }, facts.examples);
    let view = View { seen: Row { facts, level: Tag { tag: format!("{level:?}") } } };
    self.calls.borrow_mut().push((action.to_owned(), view.clone()));
    view
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.calls.borrow().last().expect("a call before the state").1.clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let pick = |name: &str| step.nondet_picks.get(name).unwrap_or_else(|| panic!("missing {name}")).clone();
    self.observe(
      &step.action_taken,
      Facts {
        layers: Tag::deserialize(pick("layers"))?,
        green: u32::deserialize(pick("green"))?,
        counted: u32::deserialize(pick("counted"))?,
        examples: u32::deserialize(pick("examples"))?,
      },
    );
    Ok(())
  }
}

fn replay(driver: &Replay, name: &str) -> std::result::Result<(), String> {
  let (spec, main, seed) = (SPEC.to_owned(), Some(MAIN.to_owned()), "0x3535".to_owned());
  let test_name = format!("{MAIN} {name}");
  match (ReplayMode::from_env()?, name) {
    | (ReplayMode::Cache, _) => {
      let directory = Path::new(env!("CARGO_MANIFEST_DIR"));
      replay_cached_entry(directory, &format!("{MAIN}/{name}"), |action, fields| {
        Ok(driver.observe(
          action,
          Facts {
            layers: Tag::deserialize(&fields["layers"]).map_err(|err| err.to_string())?,
            green: json_u32(fields, "green")?,
            counted: json_u32(fields, "counted")?,
            examples: json_u32(fields, "examples")?,
          },
        ))
      })
    },
    | (ReplayMode::Live, "init") => run_test(
      driver.clone(),
      Config {
        test_name,
        gen_config: RunConfig {
          spec,
          main,
          init: Some("init".into()),
          step: Some("step".into()),
          max_samples: Some(8),
          max_steps: Some(8),
          seed,
        },
      },
    )
    .map_err(|err| format!("{err:#}")),
    | (ReplayMode::Live, _) => run_test(
      driver.clone(),
      Config { test_name, gen_config: TestConfig { spec, main, test: name.into(), max_samples: Some(1), seed } },
    )
    .map_err(|err| format!("{err:#}")),
  }
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn replays_levels_and_random_walks() {
  let driver = Replay::default();
  replay(&driver, "levelsTest").unwrap();
  assert_eq!(driver.calls.borrow().len(), 7);
  let walks = Replay::default();
  replay(&walks, "init").unwrap();
  let calls = walks.calls.borrow();
  let levels: BTreeSet<_> = calls.iter().map(|(_, view)| view.seen.level.tag.as_str()).collect();
  assert_eq!(levels, BTreeSet::from(["Usable", "Beta", "InProgress", "DomainOnly"]));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn no_suites_cannot_be_usable() {
  let driver = Replay::default();
  let error = replay(&driver, "mutantPromoteTest").expect_err("the model treats 0/0 as full coverage");
  assert!(error.to_ascii_lowercase().contains("state invariant failed"), "{error}");
  let calls = driver.calls.borrow();
  assert_eq!(calls.len(), 2, "divergence immediately after init");
  let (action, view) = &calls[1];
  assert_eq!(action, "MutantPromote");
  assert_eq!(view.seen.facts.counted, 0);
  assert_eq!(view.seen.level.tag, "Beta");
}
