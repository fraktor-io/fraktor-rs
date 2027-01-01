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

//! Setups of the user whose `Drop` panics (#4018).

use std::panic::panic_any;
use std::sync::{Arc, Mutex, PoisonError};

use fraktor_actor::adaptor::ManualRuntimeSetup;
use fraktor_actor_kernel::kernel::actor::error::ConfigurationError;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, Setup};
use fraktor_actor_kernel::kernel::runtime_setup::{PreparedBoundary, RuntimeSource};

/// A panic of the user, which no drop may hide.
#[derive(Debug, PartialEq)]
pub struct OwnPanic;

/// The numbers of the setups that have been dropped, in their order.
#[derive(Clone, Debug, Default)]
pub struct Drops(Arc<Mutex<Vec<usize>>>);

impl Drops {
  pub fn seen(&self) -> Vec<usize> {
    self.0.lock().unwrap_or_else(PoisonError::into_inner).clone()
  }

  fn note(&self, number: usize) {
    self.0.lock().unwrap_or_else(PoisonError::into_inner).push(number);
  }
}

/// A setup whose drop notes its number and panics. Each `KIND` is a type of its own, and a set holds
/// one setup of each. A setup that `RUNS` systems brings a runtime, of which a set holds only one.
#[derive(Debug)]
pub struct PanickingSetup<const KIND: usize, const RUNS: bool> {
  pub number: usize,
  drops: Drops,
}

impl<const KIND: usize, const RUNS: bool> PanickingSetup<KIND, RUNS> {
  pub fn new(number: usize, drops: &Drops) -> Self {
    Self { number, drops: drops.clone() }
  }
}

impl<const KIND: usize, const RUNS: bool> RuntimeSource for PanickingSetup<KIND, RUNS> {
  fn prepare(&self, setup: ActorSystemSetup) -> Result<PreparedBoundary, ConfigurationError> {
    ManualRuntimeSetup::new().prepare(setup)
  }
}

impl<const KIND: usize, const RUNS: bool> Setup for PanickingSetup<KIND, RUNS> {
  fn runtime_source(&self) -> Option<&dyn RuntimeSource> {
    RUNS.then_some(self as &dyn RuntimeSource)
  }
}

impl<const KIND: usize, const RUNS: bool> Drop for PanickingSetup<KIND, RUNS> {
  fn drop(&mut self) {
    self.drops.note(self.number);
    panic!("the drop of setup {} panics (expected)", self.number);
  }
}

/// A setup that panics as a set asks it for a runtime, and again as it is dropped.
#[derive(Debug)]
pub struct FailingSource {
  _dropped: PanickingSetup<5, false>,
}

impl FailingSource {
  pub fn new(number: usize, drops: &Drops) -> Self {
    Self { _dropped: PanickingSetup::new(number, drops) }
  }
}

impl Setup for FailingSource {
  fn runtime_source(&self) -> Option<&dyn RuntimeSource> {
    panic_any(OwnPanic)
  }
}
