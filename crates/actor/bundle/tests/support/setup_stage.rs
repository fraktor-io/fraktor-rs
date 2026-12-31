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
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use serde::Deserialize;

use super::bystander::Bystander;
use super::panicking_setup::{Drops, PanickingSetup};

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

/// The panic of the owner of a set.
struct OwnPanic;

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
    self.added += 1;
    let (set, number, drops) = (self.take_set(), self.added, self.drops.clone());
    self.set = self.called(|| match kind {
      | Kind::First => set.with_setup(FirstSetup::new(number, &drops)),
      | Kind::Second => set.with_setup(SecondSetup::new(number, &drops)),
      | Kind::OneRuntime => set.with_setup(OneRuntimeSetup::new(number, &drops)),
      | Kind::OtherRuntime => set.with_setup(OtherRuntimeSetup::new(number, &drops)),
    });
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

  /// How many panics of its own the owner got back.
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
