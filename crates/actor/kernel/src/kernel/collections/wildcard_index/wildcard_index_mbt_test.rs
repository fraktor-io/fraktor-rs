// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the runs of `specs/wildcard_index.qnt` against the real
//! [`WildcardIndex`](super::super::WildcardIndex) (#1922).
//!
//! The first eight runs are the cases of Pekko v2.0.0's
//! `WildcardIndexSpec.scala:22-98`. After every step the replay compares what
//! the operation returned, `is_empty` and the number of steps taken. The
//! driver keeps the index each insert was called on, and `FindBefore` looks
//! into that one, so an insert that changed its receiver would be seen.

use alloc::{format, string::String, vec::Vec};
use core::mem;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{runner::run_test, Config, Driver, Result, State, Step};
use serde::Deserialize;

use super::super::{WildcardIndex, WildcardIndexError};
use crate::kernel::actor::error::IllegalStateException;
use crate::kernel::tests::{assert_rejects_run_mutants, named_mbt_config, pick_i64, pick_value, RunMutant};

const SPEC: &str = "../../crates/actor/bundle/specs/interface/wildcard_index_contract.qnt";
const SEED: &str = "0x1922";
const RUNS: [&str; 11] = [
  "insertArraysTest",
  "findInsertedTest",
  "singleWildcardTest",
  "wildcardSuffixTest",
  "doubleWildcardAsSuffixTest",
  "emptyIndexTest",
  "terminalDoubleWildcardTest",
  "nonTerminalDoubleWildcardTest",
  "precedenceTest",
  "fallbackTest",
  "portRulesTest",
];

/// What the last operation returned.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Answer {
  Nothing,
  Inserted,
  Rejected(String),
  NoMatch,
  Match(i64),
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  step: u64,
  answer: Answer,
  index_empty: bool,
}

struct IndexDriver {
  current: WildcardIndex<i64>,
  before: WildcardIndex<i64>,
  step: u64,
  answer: Answer,
}

impl Default for IndexDriver {
  fn default() -> Self {
    Self { current: WildcardIndex::new(), before: WildcardIndex::new(), step: 0, answer: Answer::Nothing }
  }
}

fn insert(index: &WildcardIndex<i64>, step: &dyn StepView) -> Result<(WildcardIndex<i64>, Answer)> {
  let elems: Vec<String> = pick_value(step, "elems")?;
  let elems: Vec<&str> = elems.iter().map(String::as_str).collect();
  Ok(match index.insert(&elems, pick_i64(step, "value")?) {
    | Ok(next) => (next, Answer::Inserted),
    | Err(WildcardIndexError::DoubleWildcardAsSuffix { element }) => (index.clone(), Answer::Rejected(element)),
  })
}

fn find(index: &WildcardIndex<i64>, step: &dyn StepView) -> Result<Answer> {
  let elems: Vec<String> = pick_value(step, "elems")?;
  let elems: Vec<&str> = elems.iter().map(String::as_str).collect();
  Ok(index.find(&elems).map_or(Answer::NoMatch, |value| Answer::Match(*value)))
}

impl ReplayDriver for IndexDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["observed"], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let taken = self.step + 1;
    match step.action_taken() {
      | "Init" => *self = Self::default(),
      | "Reset" => *self = Self { step: taken, ..Self::default() },
      | "Insert" => {
        let (next, answer) = insert(&self.current, step)?;
        self.before = mem::replace(&mut self.current, next);
        self.answer = answer;
        self.step = taken;
      },
      | "Find" => {
        self.answer = find(&self.current, step)?;
        self.step = taken;
      },
      | "FindBefore" => {
        self.answer = find(&self.before, step)?;
        self.step = taken;
      },
      | other => return Err(IllegalStateException::new(format!("unexpected wildcard index action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for IndexDriver {
  type State = Observed;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<IndexDriver> for Observed {
  fn from_driver(driver: &IndexDriver) -> Result<Self> {
    Ok(Self { step: driver.step, answer: driver.answer.clone(), index_empty: driver.current.is_empty() })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn wildcard_index_follows_each_run_of_its_model() {
  let mut failures = Vec::new();
  for run in RUNS {
    if let Err(error) = {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(
          env!("CARGO_MANIFEST_DIR"),
          &(named_mbt_config(SPEC, run, SEED)),
          IndexDriver::default(),
        )
      } else {
        run_test(IndexDriver::default(), named_mbt_config(SPEC, run, SEED))
      }
    } {
      failures.push(format!("{run}: {error:#}"));
    }
  }
  assert!(failures.is_empty(), "the real index does not follow these runs:\n{}", failures.join("\n"));
}

/// The broken models. Each breaks one rule, and the real index rejects the
/// run that shows the rule, at the step the control names and on the field the
/// rule decides.
const MUTANTS: [RunMutant<'static, Observed>; 14] = [
  // The root emptiness ignores suffix children, as Pekko's does.
  RunMutant {
    name: "root-ignores-suffix-children",
    from: "bool = t.keys() == Set(0)",
    to: "bool = nodeEmpty(t, 0)",
    run: "wildcardSuffixTest",
    at: "Insert",
    differs: |model, rust| model.step == 1 && model.index_empty != rust.index_empty,
  },
  // A suffix pattern inserted again loses its subtree, as Pekko's does.
  RunMutant {
    name: "suffix-reinsert-drops-subtree",
    from: "if (has(st.t, reached)) st.t else st.t.put(reached, NoValue)",
    to: "if (has(st.t, reached) and k <= DoubleStar) st.t else st.t.keys().filter(n => n / B != reached).mapBy(n => st.t.get(n)).put(reached, NoValue)",
    run: "portRulesTest",
    at: "Find",
    differs: |model, rust| model.step == 3 && model.answer != rust.answer,
  },
  // The "*" child wins over the exact child.
  RunMutant {
    name: "star-before-exact",
    from: "else if (has(t, child(st.node, k))) { ...st, node: child(st.node, k) }\n      else if (has(t, child(st.node, Star))) { ...st, node: child(st.node, Star) }",
    to: "else if (has(t, child(st.node, Star))) { ...st, node: child(st.node, Star) }\n      else if (has(t, child(st.node, k))) { ...st, node: child(st.node, k) }",
    run: "precedenceTest",
    at: "Find",
    differs: |model, rust| model.step == 3 && model.answer != rust.answer,
  },
  // A suffix child wins over the "*" child.
  RunMutant {
    name: "suffix-before-star",
    from: "else if (has(t, child(st.node, Star))) { ...st, node: child(st.node, Star) }\n      else if (suffixes != Set()) { ...st, node: child(st.node, suffixes.fold(B, (m, s) => if (s < m) s else m)) }",
    to: "else if (suffixes != Set()) { ...st, node: child(st.node, suffixes.fold(B, (m, s) => if (s < m) s else m)) }\n      else if (has(t, child(st.node, Star))) { ...st, node: child(st.node, Star) }",
    run: "precedenceTest",
    at: "Find",
    differs: |model, rust| model.step == 6 && model.answer != rust.answer,
  },
  // The last matching suffix in key order wins.
  RunMutant {
    name: "last-suffix-wins",
    from: "suffixes.fold(B, (m, s) => if (s < m) s else m)",
    to: "suffixes.fold(0, (m, s) => if (s > m) s else m)",
    run: "portRulesTest",
    at: "Find",
    differs: |model, rust| model.step == 7 && model.answer != rust.answer,
  },
  // A dead end does not fall back to the double-wildcard tree.
  RunMutant {
    name: "no-fallback",
    from: "\n    else findDouble(ts.double, ks)",
    to: "\n    else NoMatch",
    run: "fallbackTest",
    at: "Find",
    differs: |model, rust| model.step == 3 && model.answer != rust.answer,
  },
  // A node that holds only suffix children answers for itself.
  RunMutant {
    name: "node-counts-suffix-children",
    from: "1.to(DoubleStar).forall(",
    to: "1.to(19).forall(",
    run: "fallbackTest",
    at: "Find",
    differs: |model, rust| model.step == 3 && model.answer != rust.answer,
  },
  // The double-wildcard walk forgets the "**" child it passed.
  RunMutant {
    name: "alternative-dropped",
    from: "else { node: alt, alt: alt, done: true }",
    to: "else { node: -1, alt: alt, done: true }",
    run: "terminalDoubleWildcardTest",
    at: "Find",
    differs: |model, rust| model.step == 3 && model.answer != rust.answer,
  },
  // The "**" child passed on the way wins when the elements run out.
  RunMutant {
    name: "alternative-over-reached-node",
    from: "{ node: end.node, alive: end.node >= 0 }",
    to: "{ node: if (end.alt >= 0) end.alt else end.node, alive: end.alt >= 0 or end.node >= 0 }",
    run: "fallbackTest",
    at: "Find",
    differs: |model, rust| model.step == 12 && model.answer != rust.answer,
  },
  // The double-wildcard walk follows suffix children.
  RunMutant {
    name: "double-walk-follows-suffix",
    from: "else { node: alt, alt: alt, done: true }",
    to: "else if (has(t, child(st.node, 16))) { ...st, node: child(st.node, 16), alt: alt }\n      else { node: alt, alt: alt, done: true }",
    run: "fallbackTest",
    at: "Find",
    differs: |model, rust| model.step == 16 && model.answer != rust.answer,
  },
  // A pattern without a terminal "**" goes to the double-wildcard tree.
  RunMutant {
    name: "single-pattern-in-double-tree",
    from: "{ ...trees, single: grow(trees.single, ",
    to: "{ ...trees, double: grow(trees.double, ",
    run: "wildcardSuffixTest",
    at: "Find",
    differs: |model, rust| model.step == 4 && model.answer != rust.answer,
  },
  // A second insert of a pattern keeps its first value.
  RunMutant {
    name: "first-value-kept",
    from: "walked.t.put(walked.node, value)",
    to: "if (walked.t.get(walked.node) != NoValue) walked.t else walked.t.put(walked.node, value)",
    run: "precedenceTest",
    at: "Find",
    differs: |model, rust| model.step == 12 && model.answer != rust.answer,
  },
  // An insert changes the index it was called on.
  RunMutant {
    name: "insert-changes-receiver",
    from: "look(before, elems, ",
    to: "look(trees, elems, ",
    run: "insertArraysTest",
    at: "FindBefore",
    differs: |model, rust| model.step == 2 && model.answer != rust.answer,
  },
  // The error names the first element, not the rejected one.
  RunMutant {
    name: "rejects-first-element",
    from: "Rejected(rejected[0])",
    to: "Rejected(elems[0])",
    run: "portRulesTest",
    at: "Insert",
    differs: |model, rust| model.step == 8 && model.answer != rust.answer,
  },
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn wildcard_index_rejects_each_mutant_of_its_model() {
  assert_rejects_run_mutants(SPEC, SEED, &MUTANTS, IndexDriver::default);
}
