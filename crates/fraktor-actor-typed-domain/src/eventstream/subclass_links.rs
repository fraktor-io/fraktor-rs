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

//! The declared subclass links of the typed event stream, closed under
//! transitivity.

use alloc::vec::Vec;

use crate::eventstream::SubclassRoute;

#[cfg(test)]
#[path = "subclass_links_test.rs"]
mod tests;

/// The routes between event classes that declared subclass links make.
///
/// Pekko routes an event to the subscribers of its class and of every
/// superclass the JVM knows (`event/EventStream.scala:46`,
/// `isSubclass = y.isAssignableFrom(x)`). Rust has no run-time class
/// hierarchy, so each link is declared, and this value keeps the declared
/// links closed under transitivity. A route `(from, to)` means an event of
/// class `from` reaches the subscribers of `to`. Classes are named by `K`,
/// such as a `TypeId`.
///
/// Mirrors `typed_event_subclass_links.qnt`, whose invariants the Lean target
/// `EventSubclassLinks` proves.
#[derive(Clone, Debug)]
pub struct SubclassLinks<K> {
  routes: Vec<(K, K)>,
}

impl<K: Copy + Eq> SubclassLinks<K> {
  /// Creates links with no declaration: every class reaches only itself.
  #[must_use]
  pub const fn new() -> Self {
    Self { routes: Vec::new() }
  }

  /// Declares that `child` is a subclass of `parent`, and returns the routes
  /// the declaration adds, each with its recipe.
  ///
  /// A new route starts at `child` or at a class with a route into `child`,
  /// and ends at `parent` or at a class `parent` has a route to. Routes that
  /// already exist, and routes from a class to itself, are not added, so a
  /// repeated declaration adds nothing.
  ///
  /// Written as index `while` loops, as `AttributeLookup` is, so that Aeneas extracts it for Lean.
  pub fn declare(&mut self, child: K, parent: K) -> Vec<SubclassRoute<K>> {
    let mut added = Vec::new();
    if child == parent {
      return added;
    }
    let belows = self.belows(child);
    let aboves = self.aboves(parent);
    let mut i = 0;
    while i < belows.len() {
      let (from, below) = belows[i];
      self.add_from(from, below, &aboves, &mut added);
      i += 1;
    }
    self.record(&added);
    added
  }

  /// Returns whether an event of class `from` reaches the subscribers of
  /// `to`: the classes are the same, or a route leads from one to the other.
  ///
  /// Written as index `while` loops, as `AttributeLookup` is, so that Aeneas extracts it for Lean.
  #[must_use]
  pub fn reaches(&self, from: K, to: K) -> bool {
    from == to || self.has_route(from, to)
  }

  /// Whether the route `from -> to` exists.
  fn has_route(&self, from: K, to: K) -> bool {
    let mut i = 0;
    while i < self.routes.len() {
      let (route_from, route_to) = self.routes[i];
      if route_from == from && route_to == to {
        return true;
      }
      i += 1;
    }
    false
  }

  /// `child`, then every class with a route into `child`.
  fn belows(&self, child: K) -> Vec<(K, bool)> {
    let mut belows = Vec::new();
    belows.push((child, false));
    let mut i = 0;
    while i < self.routes.len() {
      let (from, to) = self.routes[i];
      if to == child {
        belows.push((from, true));
      }
      i += 1;
    }
    belows
  }

  /// `parent`, then every class `parent` has a route to.
  fn aboves(&self, parent: K) -> Vec<(K, bool)> {
    let mut aboves = Vec::new();
    aboves.push((parent, false));
    let mut i = 0;
    while i < self.routes.len() {
      let (from, to) = self.routes[i];
      if from == parent {
        aboves.push((to, true));
      }
      i += 1;
    }
    aboves
  }

  /// Adds to `added` the new routes from `from` to each of `aboves`.
  fn add_from(&self, from: K, below: bool, aboves: &[(K, bool)], added: &mut Vec<SubclassRoute<K>>) {
    let mut j = 0;
    while j < aboves.len() {
      let (to, above) = aboves[j];
      if from != to && !self.has_route(from, to) {
        added.push(SubclassRoute::new(from, to, below, above));
      }
      j += 1;
    }
  }

  /// Keeps the routes of `added`.
  fn record(&mut self, added: &[SubclassRoute<K>]) {
    let mut k = 0;
    while k < added.len() {
      self.routes.push((added[k].from(), added[k].to()));
      k += 1;
    }
  }
}

impl<K: Copy + Eq> Default for SubclassLinks<K> {
  fn default() -> Self {
    Self::new()
  }
}
