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

//! What the replays share that take the walks of a model on real actor systems:
//! the board on which a walk and the threads of its system tell each other what
//! happens, and the trail on which the differences are noted.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::rc::Rc;
use std::result;
use std::sync::{Condvar, Mutex};
use std::time::Duration;

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::StepView;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer};

/// How long the threads get to show what a step of a walk leads to.
fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(5))
}

/// Where a walk and the threads of its system tell each other what happens.
#[derive(Default)]
pub(crate) struct Board<F> {
  facts: Mutex<F>,
  changed: Condvar,
}

impl<F> Board<F> {
  pub(crate) fn change<T>(&self, change: impl FnOnce(&mut F) -> T) -> T {
    let changed = change(&mut self.facts.lock().expect("facts"));
    self.changed.notify_all();
    changed
  }

  /// Holds a thread until the walk has said what `word` looks for.
  pub(crate) fn hold<T>(&self, word: impl Fn(&mut F) -> Option<T>) -> T {
    let mut facts = self.facts.lock().expect("facts");
    loop {
      if let Some(said) = word(&mut facts) {
        return said;
      }
      facts = self.changed.wait(facts).expect("facts");
    }
  }

  /// Waits for the threads, and returns whether they were in time.
  pub(crate) fn wait_until(&self, shown: impl Fn(&mut F) -> bool) -> bool {
    let facts = self.facts.lock().expect("facts");
    let waited = self.changed.wait_timeout_while(facts, limit(), |facts| !shown(facts)).expect("facts");
    !waited.1.timed_out()
  }
}

/// What one can see after a step, in the model or of the system.
pub(crate) trait Seen: Debug {
  /// Names the fields in which `system` differs from `model`.
  fn differences(model: &Self, system: &Self) -> Vec<&'static str>;
}

/// A step, and the fields in which the system differs after it.
pub(crate) type Place = (String, Vec<&'static str>);

/// Where the walks and the systems differ. `quint-connect` reads the walks in the
/// order of the file system and stops at the first error, so a difference is noted
/// here and the replay goes on with the next walk.
#[derive(Clone, Debug, Default)]
pub(crate) struct Trail(Rc<RefCell<Steps>>);

#[derive(Debug, Default)]
struct Steps {
  /// Each kind of step that was compared.
  taken: BTreeSet<String>,
  current: String,
  /// Whether the rest of the walk says nothing more.
  is_over: bool,
  /// Whether the threads were too slow once, so that no further walk is replayed.
  gave_up: bool,
  /// The first difference of each walk, with an example.
  differences: BTreeMap<Place, String>,
}

impl Trail {
  /// Notes that a walk begins.
  pub(crate) fn begins(&self) {
    self.0.borrow_mut().is_over = false;
  }

  /// Notes the step `action` as one of the kind `kind`, and returns whether the
  /// walk is still to be followed.
  pub(crate) fn takes(&self, action: &str, kind: String) -> bool {
    let mut steps = self.0.borrow_mut();
    steps.is_over |= steps.gave_up;
    if !steps.is_over {
      steps.taken.insert(kind);
      steps.current = action.to_owned();
    }
    !steps.is_over
  }

  pub(crate) fn is_over(&self) -> bool {
    self.0.borrow().is_over
  }

  /// The threads have not shown in time what the step leads to. No further step is
  /// followed.
  pub(crate) fn gives_up(&self) {
    self.0.borrow_mut().gave_up = true;
  }

  fn compare<S: Seen>(&self, model: &S, system: &S) {
    let mut steps = self.0.borrow_mut();
    let fields = S::differences(model, system);
    if !fields.is_empty() {
      let place = (steps.current.clone(), fields);
      steps.differences.entry(place).or_insert_with(|| format!("model {model:?}, system {system:?}"));
      steps.is_over = true;
    }
  }

  /// Fails when the threads were too slow once: no walk was replayed after that.
  pub(crate) fn assert_replayed_to_the_end(&self) {
    let steps = self.0.borrow();
    let (current, differences) = (&steps.current, &steps.differences);
    assert!(
      !steps.gave_up,
      "the threads were too slow at {current}, and no walk was replayed after it: {differences:#?}"
    );
  }

  pub(crate) fn taken(&self) -> BTreeSet<String> {
    self.0.borrow().taken.clone()
  }

  /// The first difference of each walk, with an example.
  pub(crate) fn differences(&self) -> BTreeMap<Place, String> {
    self.0.borrow().differences.clone()
  }
}

/// A state of the model, or what the replay sees with the trail to note it in.
#[derive(Debug)]
pub(crate) struct Compared<S> {
  seen: Option<S>,
  trail: Option<Trail>,
}

impl<S> Compared<S> {
  /// What the replay sees of the system. It sees nothing once the walk is over.
  pub(crate) fn of_system(seen: Option<S>, trail: &Trail) -> Self {
    Self { seen, trail: Some(trail.clone()) }
  }
}

impl<'de, S: Deserialize<'de>> Deserialize<'de> for Compared<S> {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Ok(Self { seen: Some(S::deserialize(deserializer)?), trail: None })
  }
}

impl<S: Seen> PartialEq for Compared<S> {
  fn eq(&self, other: &Self) -> bool {
    let (model, system) = if self.trail.is_some() { (other, self) } else { (self, other) };
    if let (Some(model), Some(seen), Some(trail)) = (&model.seen, &system.seen, &system.trail) {
      trail.compare(model, seen);
    }
    true
  }
}

/// The value that `step` has picked for `name`.
pub(crate) fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("{} has no `{name}`", step.action_taken()));
  T::deserialize(value.clone()).expect("a value of the model")
}
