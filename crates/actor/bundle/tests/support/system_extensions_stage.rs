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

//! One system whose extensions panic as they are dropped, and its owner (#4019).

use std::collections::BTreeSet;
use std::panic::{catch_unwind, panic_any, AssertUnwindSafe};
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

use super::bystander::Bystander;
use super::panicking_extension::{DropLog, Gone, PanickingAdapter, PanickingExtensionId};

/// Where a system is in its life.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub enum Phase {
  Unmade,
  Running,
  /// It has terminated, and its owner still has it.
  Ended,
  Dropped,
  /// Its owner has panicked.
  Unwound,
}

/// What the owner of the system knows of its adapter.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub enum Adapter {
  Absent,
  Present,
  Gone,
}

/// The panic of the owner of a system.
struct OwnPanic;

/// The owner of a system, and what it sees.
pub struct Stage {
  platform: ActorSystemSetup,
  phase: Phase,
  system: Option<ActorSystem>,
  bystander: Bystander,
  log: DropLog,
  created: usize,
  refused: usize,
  has_adapter: bool,
  caller_panics: usize,
  own_panics: usize,
}

impl Stage {
  /// Nobody has started a system yet. It will start on `platform`.
  pub fn new(platform: ActorSystemSetup) -> Self {
    Self {
      platform,
      phase: Phase::Unmade,
      system: None,
      bystander: Bystander::new(),
      log: DropLog::default(),
      created: 0,
      refused: 0,
      has_adapter: false,
      caller_panics: 0,
      own_panics: 0,
    }
  }

  /// Runs `body` as the owner of the system does, and notes the panic that comes back.
  fn guarded<R>(&mut self, body: impl FnOnce() -> R) -> Option<R> {
    match catch_unwind(AssertUnwindSafe(body)) {
      | Ok(result) => return Some(result),
      | Err(payload) if payload.is::<OwnPanic>() => self.own_panics += 1,
      | Err(_) => self.caller_panics += 1,
    }
    None
  }

  fn take_system(&mut self) -> ActorSystem {
    self.system.take().expect("the owner has the system")
  }

  pub fn start(&mut self) {
    let boundary = Arc::new(ChannelBoundary::new());
    self.system = Some(ActorSystem::with_setup("SystemExtensions", boundary, self.platform.clone()));
    self.phase = Phase::Running;
  }

  /// Registers the next extension, which the system keeps or refuses.
  pub fn register(&mut self, refuses: bool) {
    self.created += 1;
    self.refused += usize::from(refuses);
    let make = if refuses { PanickingExtensionId::refused } else { PanickingExtensionId::new };
    let id = make(self.created, &self.log);
    let mut system = self.take_system();
    let failure = self.guarded(|| system.register_extension(&id).err());
    self.system = Some(system);
    if let Some(failure) = failure {
      assert_eq!(failure, refuses.then(PanickingExtensionId::failure), "what the registration returns");
    }
  }

  pub fn adapt(&mut self) {
    PanickingAdapter::install(self.system.as_ref().expect("the owner has the system"), &self.log);
    self.has_adapter = true;
  }

  pub fn terminate(&mut self) {
    let mut system = self.take_system();
    let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
    system.terminate_and_run().try_await_result(limit).expect("the system ends");
    self.system = Some(system);
    self.phase = Phase::Ended;
  }

  /// Takes the system from its owner.
  pub fn end(&mut self, end: Phase) {
    let system = self.take_system();
    match end {
      | Phase::Dropped => self.guarded(|| drop(system)),
      | Phase::Unwound => self.guarded(|| {
        let _held = system;
        panic_any(OwnPanic)
      }),
      | other => panic!("{other:?} is no end of a system"),
    };
    self.phase = end;
  }

  pub fn phase(&self) -> Phase {
    self.phase
  }

  /// How many extensions the system keeps now.
  pub fn held(&self) -> usize {
    if self.is_gone() {
      0
    } else {
      self.created - self.refused
    }
  }

  fn is_gone(&self) -> bool {
    matches!(self.phase, Phase::Dropped | Phase::Unwound)
  }

  fn gone(&self) -> Vec<Gone> {
    self.log.after(if self.is_gone() { self.created + usize::from(self.has_adapter) } else { self.refused })
  }

  /// The numbers of the extensions that are gone.
  pub fn dropped(&self) -> BTreeSet<usize> {
    numbers(&self.gone(), |_| true)
  }

  pub fn adapter(&self) -> Adapter {
    match (self.gone().contains(&Gone::Adapter), self.has_adapter) {
      | (true, _) => Adapter::Gone,
      | (false, true) => Adapter::Present,
      | (false, false) => Adapter::Absent,
    }
  }

  /// The numbers of the extensions that went after the adapter.
  pub fn behind_adapter(&self) -> BTreeSet<usize> {
    let gone = self.gone();
    let adapter = gone.iter().position(|gone| *gone == Gone::Adapter).unwrap_or(gone.len());
    numbers(&gone[adapter..], |_| true)
  }

  /// The numbers of the extensions that found the map of the extensions locked as they went.
  pub fn under_lock(&self) -> BTreeSet<usize> {
    numbers(&self.gone(), |under_lock| under_lock)
  }

  /// How many drops failed the owner of the system.
  pub fn caller_panics(&self) -> usize {
    self.caller_panics
  }

  /// How many panics of its own the owner got back.
  pub fn own_panics(&self) -> usize {
    self.own_panics
  }

  /// Returns whether a system beside this one still works.
  pub fn others_run(&mut self) -> bool {
    self.bystander.runs()
  }
}

/// The numbers of the extensions in `gone` that `counts` takes by what they found.
fn numbers(gone: &[Gone], counts: impl Fn(bool) -> bool) -> BTreeSet<usize> {
  let number = |gone: &Gone| match gone {
    | Gone::Extension { number, under_lock } if counts(*under_lock) => Some(*number),
    | _ => None,
  };
  gone.iter().filter_map(number).collect()
}
