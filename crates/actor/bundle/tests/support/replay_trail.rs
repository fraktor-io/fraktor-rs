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

//! Where each replayed trace first differs from its model.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use quint_connect::runner::{Config, RunConfig};
use serde::{Deserialize, Deserializer};

/// The state that a model and the system are compared by.
pub trait Fields {
  /// Returns each compared field with its value.
  fn fields(&self) -> Vec<(&'static str, String)>;
}

/// A field that differs, with its value in the model and its value in the system.
pub type Difference = (&'static str, String, String);

/// The first difference of each trace: the action it came after, and the fields.
pub type Differences = BTreeMap<String, BTreeSet<Difference>>;

/// The differences of a broken model whose traces all leave the system after
/// `action`, each in one of `found`: a field, its value in the model, and its
/// value in the system.
pub fn differences_after(action: &str, found: &[(&'static str, &str, &str)]) -> Differences {
  let found = found.iter().map(|(field, model, system)| (*field, model.to_string(), system.to_string()));
  Differences::from([(action.to_string(), found.collect())])
}

/// The steps that a replay has taken, and where they differ from the model.
#[derive(Debug, Default)]
pub struct Trail {
  trace: Vec<String>,
  diverged: bool,
  steps: usize,
  differences: Differences,
}

impl Trail {
  /// Notes the next step. Returns `false` once the trace has left the model,
  /// because what comes after that says nothing.
  pub fn begin(&mut self, action: &str) -> bool {
    if action == "init" {
      self.diverged = false;
      self.trace.clear();
    }
    self.steps += 1;
    self.trace.push(action.to_string());
    !self.diverged
  }

  /// Returns how many steps the replay took, and where it differs.
  pub fn outcome(&self) -> (usize, Differences) {
    (self.steps, self.differences.clone())
  }

  fn compare(&mut self, model: &impl Fields, system: &impl Fields) {
    if self.diverged {
      return;
    }
    let differing: Vec<_> =
      model.fields().into_iter().zip(system.fields()).filter(|(left, right)| left != right).collect();
    self.diverged = !differing.is_empty();
    let action = self.trace.last().cloned().unwrap_or_default();
    for ((field, expected), (_, found)) in differing {
      eprintln!("after {:?}: `{field}` is {expected} in the model and {found} in the system", self.trace);
      self.differences.entry(action.clone()).or_default().insert((field, expected, found));
    }
  }
}

/// A state that notes its differences in the trail of the driver it was read from.
#[derive(Debug)]
pub struct Compared<S> {
  state: S,
  trail: Option<Rc<RefCell<Trail>>>,
}

impl<S> Compared<S> {
  /// The state that `trail`'s driver observes.
  pub fn observed(state: S, trail: &Rc<RefCell<Trail>>) -> Self {
    Self { state, trail: Some(Rc::clone(trail)) }
  }
}

impl<'de, S: Deserialize<'de>> Deserialize<'de> for Compared<S> {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    S::deserialize(deserializer).map(|state| Self { state, trail: None })
  }
}

impl<S: Fields> PartialEq for Compared<S> {
  fn eq(&self, other: &Self) -> bool {
    match (&self.trail, &other.trail) {
      | (Some(trail), None) => trail.borrow_mut().compare(&other.state, &self.state),
      | (None, Some(trail)) => trail.borrow_mut().compare(&self.state, &other.state),
      | _ => panic!("a state of the model is compared with one of the system"),
    }
    true
  }
}

/// Random walks of the module `main` of `spec` that take the steps of the action
/// `step`.
pub fn walks(
  (spec, main, seed): (&str, &str, &str),
  step: &str,
  (samples, steps): (usize, usize),
) -> Config<RunConfig> {
  let gen_config = RunConfig {
    spec: spec.to_string(),
    main: Some(main.to_string()),
    init: None,
    step: Some(step.to_string()),
    max_samples: Some(samples),
    max_steps: Some(steps),
    seed: seed.to_string(),
  };
  Config { test_name: format!("{main}::{step}"), gen_config }
}
