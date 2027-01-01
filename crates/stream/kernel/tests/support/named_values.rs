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

//! A table whose values panic as they are dropped, and what its owner sees (#4028).
//!
//! `crates/actor/kernel/specs/boundary/named_values_drop_boundary.qnt` is replayed in each crate that has
//! such a table. The crates may not depend on one another, so each has a copy of this file.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  mem,
  panic::{catch_unwind, panic_any, AssertUnwindSafe},
  rc::Rc,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex, PoisonError,
  },
  thread,
};

use serde::{Deserialize, Deserializer};

/// A name of a table.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
pub enum Name {
  One,
  Other,
}

/// Where a table is in its life.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
pub enum Phase {
  Unmade,
  Filling,
  /// Its owner has dropped it.
  Unused,
  /// Its owner has panicked.
  Unwound,
}

/// The value that the model has picked, if it has picked one.
pub fn chosen<'de, T: Deserialize<'de>>(pick: Option<&(impl Clone + Deserializer<'de>)>) -> Option<T> {
  pick.map(|pick| T::deserialize(pick.clone()).unwrap_or_else(|error| panic!("a pick of the model: {error}")))
}

/// A value of the user. Its drop notes its number and panics.
#[derive(Debug)]
pub struct Held {
  number: usize,
  dropped: Arc<Mutex<BTreeSet<usize>>>,
}

impl Held {
  /// Uses the value. A closure that does so owns the whole of it.
  pub fn stay(_held: &Self) {}
}

impl Drop for Held {
  fn drop(&mut self) {
    self.dropped.lock().unwrap_or_else(PoisonError::into_inner).insert(self.number);
    panic!("the drop of value {} panics (expected)", self.number);
  }
}

/// Makes the values of the user, which it numbers from 1.
#[derive(Default)]
pub struct Values {
  made: usize,
  dropped: Arc<Mutex<BTreeSet<usize>>>,
}

impl Values {
  pub fn next(&mut self) -> Held {
    self.made += 1;
    Held { number: self.made, dropped: Arc::clone(&self.dropped) }
  }

  fn dropped(&self) -> BTreeSet<usize> {
    self.dropped.lock().unwrap_or_else(PoisonError::into_inner).clone()
  }
}

/// A real collection that keeps values of the user by name.
pub trait Table: Sized {
  /// Makes an empty one.
  fn make() -> Self;

  /// Gives the next of `values` to `name`.
  fn give(self, name: Name, values: &mut Values) -> Self;
}

/// The first difference of each walk: the action before it, and each field with its value in the model and
/// in the table.
pub type Differences = BTreeMap<String, BTreeSet<(&'static str, String, String)>>;

/// What the walks have done, and where they have left the model.
#[derive(Debug, Default)]
pub struct Log {
  action: String,
  /// Whether the current walk has left the model, so that the rest of it says nothing.
  has_left: bool,
  /// Each action with its pick and its effect.
  pub taken: BTreeSet<String>,
  pub differences: Differences,
}

/// What the owner of the table has seen so far. The fields have the names of the model.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Observed {
  phase: Phase,
  dropped: BTreeSet<usize>,
  caller_panics: usize,
  own_panics: usize,
  others_run: bool,
  /// Only the real table has one.
  #[serde(skip)]
  log: Option<Rc<RefCell<Log>>>,
}

impl Observed {
  fn fields(&self) -> [(&'static str, String); 5] {
    [
      ("phase", format!("{:?}", self.phase)),
      ("dropped", format!("{:?}", self.dropped)),
      ("callerPanics", self.caller_panics.to_string()),
      ("ownPanics", self.own_panics.to_string()),
      ("othersRun", self.others_run.to_string()),
    ]
  }
}

impl PartialEq for Observed {
  /// Notes the difference in the log and agrees, so that the runner goes on with the next walk.
  fn eq(&self, other: &Self) -> bool {
    let (real, model) = if self.log.is_some() { (self, other) } else { (other, self) };
    let mut log = real.log.as_ref().expect("one side is the real table").borrow_mut();
    if !log.has_left {
      let fields = model.fields().into_iter().zip(real.fields());
      let differing: Vec<_> =
        fields.filter(|(model, real)| model != real).map(|((field, model), (_, real))| (field, model, real)).collect();
      log.has_left = !differing.is_empty();
      if log.has_left {
        let action = log.action.clone();
        log.differences.entry(action).or_default().extend(differing);
      }
    }
    true
  }
}

/// Another thread of the process, which has nothing to do with the table.
struct Bystander {
  ask: Sender<()>,
  answers: Receiver<()>,
}

impl Bystander {
  fn new() -> Self {
    let (ask, asked) = channel();
    let (answer, answers) = channel();
    thread::spawn(move || asked.into_iter().all(|()| answer.send(()).is_ok()));
    Self { ask, answers }
  }

  /// Returns whether the thread still answers.
  fn runs(&self) -> bool {
    self.ask.send(()).is_ok() && self.answers.recv().is_ok()
  }
}

/// The panic of the owner of a table.
struct OwnPanic;

/// Takes the steps of the walks as the owner of a real table.
pub struct Walks<T> {
  phase: Phase,
  table: Option<T>,
  values: Values,
  caller_panics: usize,
  own_panics: usize,
  bystander: Bystander,
  log: Rc<RefCell<Log>>,
}

impl<T: Table> Walks<T> {
  /// The walks, and the log that a test reads once the runner has consumed them.
  pub fn new() -> (Self, Rc<RefCell<Log>>) {
    let log = Rc::new(RefCell::new(Log::default()));
    let (phase, values, bystander) = (Phase::Unmade, Values::default(), Bystander::new());
    (Self { phase, table: None, values, caller_panics: 0, own_panics: 0, bystander, log: Rc::clone(&log) }, log)
  }

  /// Takes one action, with the name or the end that the model has picked for it.
  pub fn take(&mut self, action: &str, name: Option<Name>, end: Option<Phase>) {
    let mut log = self.log.borrow_mut();
    log.has_left &= action != "init";
    action.clone_into(&mut log.action);
    let has_left = log.has_left;
    drop(log);
    if !has_left {
      let taken = self.act(action, name, end);
      self.log.borrow_mut().taken.insert(taken);
    }
  }

  fn act(&mut self, action: &str, name: Option<Name>, end: Option<Phase>) -> String {
    match action {
      | "init" => {
        (self.phase, self.table, self.values) = (Phase::Unmade, None, Values::default());
        (self.caller_panics, self.own_panics) = (0, 0);
      },
      | "makeSingles" | "makePairs" | "makeFirstComes" | "makeAllStay" => {
        (self.phase, self.table) = (Phase::Filling, Some(T::make()));
      },
      | "give" | "mutantTakenNameFailsCaller" | "mutantReplacedPairAborts" => {
        let name = name.expect("the model picks a name");
        let gone = self.guarded(|table, values| Some(table.give(name, values)));
        return format!("{action} {name:?}: {gone} gone");
      },
      | "finish" | "mutantSecondPanicAborts" | "mutantPanicLeavesRest" => {
        let end = end.expect("the model picks an end");
        let gone = if self.end(end) > 1 { "several" } else { "at most one" };
        return format!("{action} {end:?}: {gone} gone");
      },
      | "mutantDropHidesOwnPanic" => {
        self.end(Phase::Unwound);
      },
      | other => panic!("unexpected action `{other}`"),
    }
    action.to_owned()
  }

  /// Brings the table to its end, and returns how many values have gone by then.
  fn end(&mut self, end: Phase) -> usize {
    self.phase = end;
    self.guarded(|table, _| match end {
      | Phase::Unused => {
        drop(table);
        None
      },
      | Phase::Unwound => {
        let _held = table;
        panic_any(OwnPanic)
      },
      | other => panic!("{other:?} is no end of a table"),
    })
  }

  /// Runs `body` as the owner of the table does, and notes the panic that comes back. A panic costs the
  /// owner the table. Returns how many values have gone by then.
  fn guarded(&mut self, body: impl FnOnce(T, &mut Values) -> Option<T>) -> usize {
    let gone = self.values.dropped().len();
    let table = mem::take(&mut self.table).expect("the owner has the table");
    let values = &mut self.values;
    match catch_unwind(AssertUnwindSafe(|| body(table, values))) {
      | Ok(table) => self.table = table,
      | Err(payload) if payload.is::<OwnPanic>() => self.own_panics += 1,
      | Err(_) => self.caller_panics += 1,
    }
    self.values.dropped().len() - gone
  }

  /// What the owner sees now, to compare with the state of the model.
  pub fn observed(&self) -> Observed {
    Observed {
      phase: self.phase,
      dropped: self.values.dropped(),
      caller_panics: self.caller_panics,
      own_panics: self.own_panics,
      others_run: self.bystander.runs(),
      log: Some(Rc::clone(&self.log)),
    }
  }
}

/// All that the walks of a table can do. `gone` has the numbers of values that can go as a name gets new
/// ones.
pub fn every_way(make: &str, gone: &[usize]) -> BTreeSet<String> {
  let gives = ["One", "Other"].into_iter().flat_map(|name| gone.iter().map(move |n| format!("give {name}: {n} gone")));
  let ends = ["Unused", "Unwound"]
    .into_iter()
    .flat_map(|end| ["several", "at most one"].map(|gone| format!("finish {end}: {gone} gone")));
  ["init", make].map(str::to_owned).into_iter().chain(gives).chain(ends).collect()
}

/// The differences of walks that leave the real table at each of `mutants`, in its own fields.
pub fn differences_at(mutants: &[&str]) -> Differences {
  let fields = |mutant: &str| -> &[(&'static str, &str, &str)] {
    match mutant {
      | "mutantSecondPanicAborts" | "mutantReplacedPairAborts" => &[("othersRun", "false", "true")],
      | "mutantPanicLeavesRest" => &[("dropped", "{1}", "{1, 2}")],
      | "mutantDropHidesOwnPanic" => &[("callerPanics", "1", "0"), ("ownPanics", "0", "1")],
      | "mutantTakenNameFailsCaller" => &[("callerPanics", "1", "0")],
      | other => panic!("unknown mutant `{other}`"),
    }
  };
  let owned = |(field, model, real): &(&'static str, &str, &str)| (*field, (*model).to_owned(), (*real).to_owned());
  mutants.iter().map(|mutant| ((*mutant).to_owned(), fields(mutant).iter().map(owned).collect())).collect()
}
