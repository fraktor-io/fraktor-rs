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

//! Why a state machine cannot handle an event in its current state.

use alloc::string::String;
use core::error;
use core::fmt;

/// Why a state machine cannot handle an event in its current state.
///
/// Stands for the `NoSuchElementException` of `stateFunctions(currentState.stateName)`
/// in `processEvent` (`FSM.scala:864`): the machine is in a state that no `when` registered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnregisteredStateError {
  state: String,
}

impl UnregisteredStateError {
  /// Creates the error of a machine whose current state prints as `state`.
  pub(crate) const fn new(state: String) -> Self {
    Self { state }
  }
}

impl fmt::Display for UnregisteredStateError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "key not found: {}", self.state)
  }
}

impl error::Error for UnregisteredStateError {}
