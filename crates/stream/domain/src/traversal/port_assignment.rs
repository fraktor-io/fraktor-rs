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

//! The order in which the ports of a traversal get their connections
//! (`PhasedFusingActorMaterializer.scala:275-406,535-543,598-641`).
//!
//! A port without a handler fails the materialization when it gets its connection, so this order decides
//! which stage is reported and how many stages were created before.

use alloc::vec::Vec;

use super::AssignedPort;

/// The number of the inlets and of the outlets of the modules visited so far. The first one is
/// `currentGlobalOffset` of Pekko.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PortAssignment {
  inlets: usize,
  outlets: usize,
}

impl PortAssignment {
  /// Starts before the first module.
  #[must_use]
  pub const fn new() -> Self {
    Self { inlets: 0, outlets: 0 }
  }

  /// Visits the next module, which has `inlets` inlets and `outlets` outlets, and returns the ports that get
  /// their connection by this visit, in this order: each inlet of the module, followed by the outlet of an
  /// earlier module that leads to it, and then the outlets of the module that lead to a visited inlet.
  ///
  /// `sources` holds for each inlet of the traversal the outlet that leads to it, and `targets` for each
  /// outlet the inlet that it leads to. An outlet to a later module waits for the visit of that module, and
  /// one without a wire never gets a connection.
  #[must_use]
  pub fn visit(
    self,
    inlets: usize,
    outlets: usize,
    sources: &[Option<usize>],
    targets: &[Option<usize>],
  ) -> (Self, Vec<AssignedPort>) {
    let (inlet, assigned) = self.assign_inlets(inlets, sources);
    self.assign_outlets(outlets, targets, inlet, assigned)
  }

  /// `wireIn` for each inlet of the module (`PhasedFusingActorMaterializer.scala:275-322`).
  fn assign_inlets(self, inlets: usize, sources: &[Option<usize>]) -> (usize, Vec<AssignedPort>) {
    let mut assigned = Vec::new();
    let mut inlet = self.inlets;
    let mut left = inlets;
    while left > 0 && inlet < sources.len() {
      assigned.push(AssignedPort::Inlet(inlet));
      if let Some(outlet) = Self::if_visited(sources[inlet], self.outlets) {
        assigned.push(AssignedPort::Outlet(outlet));
      }
      inlet += 1;
      left -= 1;
    }
    (inlet, assigned)
  }

  /// `wireOut` for each outlet of the module (`PhasedFusingActorMaterializer.scala:324-406`).
  fn assign_outlets(
    self,
    outlets: usize,
    targets: &[Option<usize>],
    visited_inlets: usize,
    mut assigned: Vec<AssignedPort>,
  ) -> (Self, Vec<AssignedPort>) {
    let mut outlet = self.outlets;
    let mut left = outlets;
    while left > 0 && outlet < targets.len() {
      if Self::if_visited(targets[outlet], visited_inlets).is_some() {
        assigned.push(AssignedPort::Outlet(outlet));
      }
      outlet += 1;
      left -= 1;
    }
    (Self { inlets: visited_inlets, outlets: outlet }, assigned)
  }

  /// The port at the other end of a wire, if it is one of the first `visited` ports.
  const fn if_visited(port: Option<usize>, visited: usize) -> Option<usize> {
    match port {
      | Some(slot) if slot < visited => port,
      | _ => None,
    }
  }
}

impl Default for PortAssignment {
  fn default() -> Self {
    Self::new()
  }
}
