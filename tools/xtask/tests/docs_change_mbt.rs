// SPDX-License-Identifier: Apache-2.0
//! Replays `tools/xtask/specs/boundary/docs_change_boundary.qnt` on `is_docs_change`, and on the
//! selector of `xtask`, which joins its answers for a whole change (#3635).
//!
//! The selector refuses a file that is not regular before it asks the classifier, so the answer for
//! a single path comes from the classifier itself. Nothing of the two is replaced: in a negative
//! control the model breaks a rule, and the replay stops where the classifier still keeps it.

use std::{cell::RefCell, collections::BTreeSet, rc::Rc};

use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};
use xtask_domain::{
  docs_change::is_docs_change,
  selection::{select, Change},
};

const SPEC: &str = "specs/boundary/docs_change_boundary.qnt";
const MAIN: &str = "docs_change_boundary";
const SEED: &str = "0x3635";

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum File {
  #[serde(rename = "RegularFile")]
  Regular,
  SymbolicLink,
  Submodule,
}

/// The text of the path of the model, whose directories and file name are apart.
fn path_text<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<String, D::Error> {
  #[derive(Deserialize)]
  struct Parts {
    directories: Vec<String>,
    stem:        String,
    suffix:      String,
  }
  let Parts { mut directories, stem, suffix } = Parts::deserialize(from)?;
  directories.push(stem + &suffix);
  Ok(directories.join("/"))
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
struct Changed {
  #[serde(deserialize_with = "path_text")]
  path: String,
  file: File,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
struct Answer {
  changed:       Changed,
  documentation: bool,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Contract {
  answers:   BTreeSet<Answer>,
  docs_only: bool,
}

#[derive(Debug, Deserialize, Eq, PartialEq)]
struct View {
  seen: Contract,
}

/// Whether the selector gives the change the route of documentation.
fn takes_docs_route<'a>(changes: impl IntoIterator<Item = &'a Changed>) -> bool {
  let changes: Vec<Change<'_>> = changes
    .into_iter()
    .map(|Changed { path, file }| Change { path, blob: "", regular: *file == File::Regular, added: false, before: "" })
    .collect();
  select(&changes).is_some_and(|plan| plan.route == "docs")
}

fn answer(changed: Changed) -> Answer {
  let documentation = is_docs_change(changed.path.as_bytes(), changed.file == File::Regular);
  Answer { changed, documentation }
}

type Log = Rc<RefCell<Vec<(String, Contract)>>>;

#[derive(Default)]
struct Replay {
  seen: Contract,
  log:  Log,
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(Self { seen: driver.seen.clone() })
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let action = step.action_taken.as_str();
    let changes = match action {
      | "Init" => BTreeSet::new(),
      | "Judge" | "MutantAccept" | "MutantReject" | "MutantAnyDocument" => {
        BTreeSet::deserialize(step.nondet_picks.get("changes").cloned().expect("a call has its changes"))?
      },
      | other => panic!("unknown action `{other}`"),
    };
    let docs_only = takes_docs_route(&changes);
    self.seen = Contract { answers: changes.into_iter().map(answer).collect(), docs_only };
    self.log.borrow_mut().push((action.to_owned(), self.seen.clone()));
    Ok(())
  }
}

/// Replays the named run, or random walks for `init`.
fn replay(name: &str) -> (Result<()>, Vec<(String, Contract)>) {
  let driver = Replay::default();
  let log = Rc::clone(&driver.log);
  let test_name = format!("{MAIN} {name}");
  let (spec, main, seed) = (SPEC.to_owned(), Some(MAIN.to_owned()), SEED.to_owned());
  let result = if name == "init" {
    let gen_config = RunConfig {
      spec,
      main,
      init: Some("init".into()),
      step: Some("step".into()),
      max_samples: Some(8),
      max_steps: Some(20),
      seed,
    };
    run_test(driver, Config { test_name, gen_config })
  } else {
    let gen_config = TestConfig { spec, main, test: name.into(), max_samples: Some(1), seed };
    run_test(driver, Config { test_name, gen_config })
  };
  let log = log.borrow().clone();
  (result, log)
}

/// Where the replay of a broken model stops, and what the classifier answers there.
#[derive(Debug, Eq, PartialEq)]
struct Divergence {
  step:      usize,
  action:    String,
  answers:   Vec<(String, bool)>,
  docs_only: bool,
}

impl Divergence {
  /// In the first step after `init`.
  fn of(action: &str, answers: &[(&str, bool)], docs_only: bool) -> Self {
    let answers = answers.iter().map(|(path, documentation)| ((*path).to_owned(), *documentation)).collect();
    Self { step: 1, action: action.to_owned(), answers, docs_only }
  }
}

fn divergence(run: &str) -> Divergence {
  let (result, mut log) = replay(run);
  let error = result.expect_err("the classifier must not follow the broken model");
  assert!(error.to_string().contains("State invariant failed"), "{run}: {error:#}");
  let step = log.len() - 1;
  let (action, Contract { answers, docs_only }) = log.remove(step);
  let answers = answers.into_iter().map(|answer| (answer.changed.path, answer.documentation)).collect();
  Divergence { step, action, answers, docs_only }
}

#[test]
fn replays_every_rule_and_random_walks() {
  // Each run, with the number of paths in each of its states.
  let runs: [(&str, &[usize]); 4] = [
    ("everyDocumentTest", &[0, 23]),
    ("everyOtherPathTest", &[0, 31]),
    ("irregularFileTest", &[0, 23, 23]),
    ("mixedChangeTest", &[0, 2, 3, 2, 1, 1, 0]),
  ];
  for (run, paths) in runs {
    let (result, log) = replay(run);
    result.unwrap_or_else(|err| panic!("{run}: {err:#}"));
    let seen: Vec<usize> = log.iter().map(|(_, contract)| contract.answers.len()).collect();
    assert_eq!(seen, paths, "{run}");
  }

  let (result, log) = replay("init");
  result.unwrap_or_else(|err| panic!("random walks: {err:#}"));
  assert_eq!(log.len(), 8 * 21);
  let shapes: BTreeSet<(Vec<bool>, bool)> = log
    .iter()
    .map(|(_, Contract { answers, docs_only })| (answers.iter().map(|a| a.documentation).collect(), *docs_only))
    .collect();
  for shape in [(vec![], false), (vec![true], true), (vec![false], false), (vec![true, false], false)] {
    assert!(shapes.contains(&shape), "no walk has the answers {shape:?}");
  }
}

#[test]
fn accept_a_symbolic_link_diverges() {
  let kept = Divergence::of("MutantAccept", &[("docs/guide.md", false)], false);
  assert_eq!(divergence("mutantSymbolicLinkTest"), kept);
}

#[test]
fn accept_the_page_of_an_action_diverges() {
  let kept = Divergence::of("MutantAccept", &[(".github/actions/setup/README.md", false)], false);
  assert_eq!(divergence("mutantActionPageTest"), kept);
}

#[test]
fn accept_a_quint_model_diverges() {
  let kept = Divergence::of("MutantAccept", &[("website/docs/model.qnt", false)], false);
  assert_eq!(divergence("mutantQuintModelTest"), kept);
}

#[test]
fn accept_the_page_of_a_crate_diverges() {
  let kept = Divergence::of("MutantAccept", &[("crates/actor/kernel/README.md", false)], false);
  assert_eq!(divergence("mutantCratePageTest"), kept);
}

#[test]
fn reject_the_ledger_data_diverges() {
  let kept = Divergence::of("MutantReject", &[("ledger/nodes.yaml", true)], true);
  assert_eq!(divergence("mutantLedgerDataTest"), kept);
}

#[test]
fn accept_a_mixed_change_diverges() {
  let answers = [("README.md", true), ("crates/actor/kernel/src/lib.rs", false)];
  let kept = Divergence::of("MutantAnyDocument", &answers, false);
  assert_eq!(divergence("mutantMixedChangeTest"), kept);
}
