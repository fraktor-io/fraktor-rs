// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! The walks of a spec over `AsyncTimeProbe`, and where a real probe departs from them.
//!
//! The walks are read first, and then each one runs on a probe of its own.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fmt::Debug,
  rc::Rc,
  result,
};

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::Result;
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

use crate::async_time::probe::{Named, Picks, Scene, Setup};

/// What a spec has after a step.
pub(crate) trait Expected: Clone + Copy + Debug + DeserializeOwned {
  fn setup(&self) -> Setup;

  /// The number of elements that the test took.
  fn taken(&self) -> i32;

  /// The values of the spec and those of the probe.
  fn compared(&self, scene: &mut Scene) -> (Vec<Named>, Vec<Named>);

  /// What the spec has left at the end of a walk, and what the probe has left.
  fn leftover(&self, scene: &mut Scene) -> (Vec<Named>, Vec<Named>);
}

/// One step of a walk, with the state that the spec has after it.
#[derive(Clone, Debug)]
pub(crate) struct Taken<E> {
  pub(crate) action: String,
  picks: Picks,
  expected: Option<E>,
}

impl<E: Expected> Taken<E> {
  pub(crate) const fn expected(&self) -> E {
    self.expected.expect("the spec has a state after each step")
  }
}

/// Where a walk first departs from the spec: the step, its action, and the values that differ.
type Divergence = (usize, String, Vec<String>);

/// Names each value that differs, with the one of the spec and the one of the probe.
fn differences((spec, probe): (Vec<Named>, Vec<Named>)) -> Vec<String> {
  let differs = spec.into_iter().zip(probe).filter(|(spec, probe)| spec != probe);
  differs.map(|((name, spec), (_, probe))| format!("{name}: expected {spec}, got {probe}")).collect()
}

fn first_divergence<E: Expected>(walk: &[Taken<E>]) -> Option<Divergence> {
  let (start, end) = (walk.first()?.expected(), walk.last()?.expected());
  let mut scene = Scene::open(start.setup());
  for (step, taken) in walk.iter().enumerate() {
    if step > 0 {
      scene.perform(&taken.action, &taken.picks);
    }
    let differences = differences(taken.expected().compared(&mut scene));
    if !differences.is_empty() {
      return Some((step, taken.action.clone(), differences));
    }
  }
  let differences = differences(end.leftover(&mut scene));
  (!differences.is_empty()).then(|| (walk.len(), String::from("rest"), differences))
}

pub(crate) type Walks<E> = Rc<RefCell<Vec<Vec<Taken<E>>>>>;

/// Records the steps of each walk.
pub(crate) struct Recorder<E> {
  pub(crate) walks: Walks<E>,
}

/// The state after a step. The side of the recorder has the walks and no state.
#[derive(Debug)]
pub(crate) struct Recorded<E> {
  expected: Option<E>,
  walks: Option<Walks<E>>,
}

impl<'de, E: Expected> Deserialize<'de> for Recorded<E> {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    #[derive(Deserialize)]
    struct Variables<E> {
      state: E,
    }
    Variables::deserialize(deserializer).map(|variables| Self { expected: Some(variables.state), walks: None })
  }
}

impl<E: Expected> PartialEq for Recorded<E> {
  /// Records the state of the spec for the last step. The probe is compared with it afterwards.
  fn eq(&self, other: &Self) -> bool {
    let (spec, recorder) = if self.walks.is_none() { (self, other) } else { (other, self) };
    let mut walks = recorder.walks.as_ref().expect("one side is the recorder").borrow_mut();
    let taken = walks.last_mut().and_then(|walk| walk.last_mut()).expect("a step comes before its state");
    taken.expected = spec.expected;
    true
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<Option<T>> {
  Ok(step.nondet_pick(name).map(|value| T::deserialize(value.clone())).transpose()?)
}

impl<E: Expected> ReplayDriver for Recorder<E> {
  type State = Recorded<E>;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let mut walks = self.walks.borrow_mut();
    if step.action_taken() == "init" {
      walks.push(Vec::new());
    }
    let walk = walks.last_mut().expect("a walk starts with `init`");
    let taken = walk.last().map_or(0, |last| last.expected().taken());
    let picks = Picks {
      amount: pick(step, "amount")?,
      duration: pick(step, "duration")?,
      element: pick(step, "element")?,
      fails: pick(step, "fails")?,
      max: pick(step, "max")?,
      second: pick(step, "second")?,
      first: taken + 1,
    };
    walk.push(Taken { action: step.action_taken().to_owned(), picks, expected: None });
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(Recorded { expected: None, walks: Some(self.walks.clone()) })
  }
}

/// Runs the walks on real probes. Returns the first divergence of each walk that has one, as the action with
/// the values that differ, and the steps where it occurred.
pub(crate) fn replay<E: Expected>(walks: &[Vec<Taken<E>>]) -> BTreeMap<(String, Vec<String>), BTreeSet<usize>> {
  let mut divergences: BTreeMap<_, BTreeSet<usize>> = BTreeMap::new();
  for (step, action, differences) in walks.iter().filter_map(|walk| first_divergence(walk)) {
    divergences.entry((action, differences)).or_default().insert(step);
  }
  divergences
}
