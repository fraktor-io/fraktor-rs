// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! One set of setups whose drops panic, its copy, and the system that starts with it (#4018).

use std::collections::BTreeSet;
use std::panic::{catch_unwind, panic_any, AssertUnwindSafe};
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, Setup};
use serde::Deserialize;

use super::bystander::Bystander;
use super::panicking_setup::{Drops, FailingSource, OwnPanic, PanickingSetup};

type FirstSetup = PanickingSetup<1, false>;
type SecondSetup = PanickingSetup<2, false>;
type OneRuntimeSetup = PanickingSetup<3, true>;
type OtherRuntimeSetup = PanickingSetup<4, true>;

/// The type of a setup.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub enum Kind {
  First,
  Second,
  OneRuntime,
  OtherRuntime,
}

/// How a set comes to its end.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
pub enum End {
  /// Its owner drops it without a system.
  Unused,
  /// Its owner panics.
  Unwound,
  /// A system does not start with it.
  Refused,
  /// The system that holds it is dropped.
  SystemGone,
}

/// Where a setup stands that fails as it joins a set.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
pub enum Join {
  /// It is added to the set that is there.
  WithSetup,
  /// It is the first of three that make a set.
  HeadOfThree,
  /// It is the second of three that make a set.
  MiddleOfThree,
  /// It is the last of three that make a set.
  TailOfThree,
  /// Another setup is added to it.
  LeftOfAnd,
  /// It is added to another setup.
  RightOfAnd,
}

/// The owner of a set, and what it sees.
pub struct Stage {
  set: Option<ActorSystemSetup>,
  copy: Option<ActorSystemSetup>,
  system: Option<ActorSystem>,
  bystander: Bystander,
  drops: Drops,
  added: usize,
  caller_panics: usize,
  own_panics: usize,
}

impl Stage {
  /// The owner has `set`, which holds no setup yet.
  pub fn new(set: ActorSystemSetup) -> Self {
    Self {
      set: Some(set),
      copy: None,
      system: None,
      bystander: Bystander::new(),
      drops: Drops::default(),
      added: 0,
      caller_panics: 0,
      own_panics: 0,
    }
  }

  /// Runs `body` as the owner of the set does, and notes the panic that comes back.
  fn called<R>(&mut self, body: impl FnOnce() -> R) -> Option<R> {
    match catch_unwind(AssertUnwindSafe(body)) {
      | Ok(result) => return Some(result),
      | Err(payload) if payload.is::<OwnPanic>() => self.own_panics += 1,
      | Err(_) => self.caller_panics += 1,
    }
    None
  }

  fn take_set(&mut self) -> ActorSystemSetup {
    self.set.take().expect("the owner has the set")
  }

  /// Adds a new setup of `kind`.
  pub fn add(&mut self, kind: Kind) {
    let (set, number, drops) = (self.take_set(), self.number(), self.drops.clone());
    self.set = self.called(|| match kind {
      | Kind::First => set.with_setup(FirstSetup::new(number, &drops)),
      | Kind::Second => set.with_setup(SecondSetup::new(number, &drops)),
      | Kind::OneRuntime => set.with_setup(OneRuntimeSetup::new(number, &drops)),
      | Kind::OtherRuntime => set.with_setup(OtherRuntimeSetup::new(number, &drops)),
    });
  }

  /// Counts a new setup, and returns its number.
  fn number(&mut self) -> usize {
    self.added += 1;
    self.added
  }

  /// Makes the set from a setup and a later one of `kind`.
  pub fn make_from_setups(&mut self, kind: Kind) {
    let (one, two, drops) = (self.number(), self.number(), self.drops.clone());
    let setups: [Arc<dyn Setup>; 2] = match kind {
      | Kind::First => [Arc::new(FirstSetup::new(one, &drops)), Arc::new(FirstSetup::new(two, &drops))],
      | Kind::Second => [Arc::new(FirstSetup::new(one, &drops)), Arc::new(SecondSetup::new(two, &drops))],
      | Kind::OneRuntime => [Arc::new(OneRuntimeSetup::new(one, &drops)), Arc::new(OneRuntimeSetup::new(two, &drops))],
      | Kind::OtherRuntime => {
        [Arc::new(OneRuntimeSetup::new(one, &drops)), Arc::new(OtherRuntimeSetup::new(two, &drops))]
      },
    };
    self.set = self.called(|| ActorSystemSetup::from_setups(setups));
  }

  /// Makes the set from a setup that a later one of `kind` is added to.
  pub fn make_with_and(&mut self, kind: Kind) {
    let (one, two, drops) = (self.number(), self.number(), self.drops.clone());
    self.set = self.called(|| match kind {
      | Kind::First => FirstSetup::new(one, &drops).and(FirstSetup::new(two, &drops)),
      | Kind::Second => FirstSetup::new(one, &drops).and(SecondSetup::new(two, &drops)),
      | Kind::OneRuntime => OneRuntimeSetup::new(one, &drops).and(OneRuntimeSetup::new(two, &drops)),
      | Kind::OtherRuntime => OneRuntimeSetup::new(one, &drops).and(OtherRuntimeSetup::new(two, &drops)),
    });
  }

  /// Lets a setup at `join` fail as the set asks it for a runtime. The caller gets no set.
  pub fn fail_to_join(&mut self, join: Join) {
    let (set, drops) = (self.take_set(), self.drops.clone());
    let failing = FailingSource::new(self.number(), &drops);
    self.set = match join {
      | Join::WithSetup => self.called(|| set.with_setup(failing)),
      | Join::LeftOfAnd | Join::RightOfAnd => {
        let first = FirstSetup::new(self.number(), &drops);
        let is_left = matches!(join, Join::LeftOfAnd);
        self.called(|| if is_left { failing.and(first) } else { first.and(failing) })
      },
      | Join::HeadOfThree | Join::MiddleOfThree | Join::TailOfThree => {
        let first: Arc<dyn Setup> = Arc::new(FirstSetup::new(self.number(), &drops));
        let second: Arc<dyn Setup> = Arc::new(SecondSetup::new(self.number(), &drops));
        let failing: Arc<dyn Setup> = Arc::new(failing);
        let setups = match join {
          | Join::HeadOfThree => [failing, first, second],
          | Join::MiddleOfThree => [first, failing, second],
          | _ => [first, second, failing],
        };
        self.called(|| ActorSystemSetup::from_setups(setups))
      },
    };
  }

  /// The set, which a running system holds.
  fn current(&self) -> Option<&ActorSystemSetup> {
    self.set.as_ref().or_else(|| self.system.as_ref().map(ActorSystem::setup))
  }

  pub fn take_copy(&mut self) {
    self.copy = self.current().cloned();
  }

  pub fn drop_copy(&mut self) {
    let copy = self.copy.take();
    self.called(|| drop(copy));
  }

  /// Starts a system with the set, on the runtime that the set brings if it brings one.
  pub fn start(&mut self) {
    let set = self.take_set();
    self.system = self.called(|| {
      if set.runtime_source().is_some() {
        ActorSystem::create_with_setup("SetupDrop", set).expect("the system starts")
      } else {
        ActorSystem::with_setup("SetupDrop", Arc::new(ChannelBoundary::new()), set)
      }
    });
  }

  /// Brings the set to its end.
  pub fn end(&mut self, end: End) {
    match end {
      | End::Unused => {
        let set = self.take_set();
        self.called(|| drop(set));
      },
      | End::Unwound => {
        let set = self.take_set();
        self.called(|| {
          let _held = set;
          panic_any(OwnPanic)
        });
      },
      | End::Refused => {
        let set = self.take_set();
        self.called(|| assert!(ActorSystem::try_create_with_setup("not a name", set).is_err(), "the name is refused"));
      },
      | End::SystemGone => {
        let system = self.system.take();
        self.called(|| drop(system));
      },
    }
  }

  /// The types of the setups in the set.
  pub fn held(&self) -> BTreeSet<Kind> {
    self.current().map(kinds_in).unwrap_or_default()
  }

  /// The types of the setups in the copy.
  pub fn copied(&self) -> BTreeSet<Kind> {
    self.copy.as_ref().map(kinds_in).unwrap_or_default()
  }

  pub fn dropped(&self) -> usize {
    self.drops.seen().len()
  }

  /// How many drops failed the owner of the set.
  pub fn caller_panics(&self) -> usize {
    self.caller_panics
  }

  /// How many panics of its own, or of a setup that failed as it joined, the owner got back.
  pub fn own_panics(&self) -> usize {
    self.own_panics
  }

  /// Returns whether a system beside the set still works.
  pub fn others_run(&mut self) -> bool {
    self.bystander.runs()
  }
}

fn kinds_in(set: &ActorSystemSetup) -> BTreeSet<Kind> {
  let found = [
    (Kind::First, set.get::<FirstSetup>().is_some()),
    (Kind::Second, set.get::<SecondSetup>().is_some()),
    (Kind::OneRuntime, set.get::<OneRuntimeSetup>().is_some()),
    (Kind::OtherRuntime, set.get::<OtherRuntimeSetup>().is_some()),
  ];
  found.into_iter().filter_map(|(kind, is_there)| is_there.then_some(kind)).collect()
}
