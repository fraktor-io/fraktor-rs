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

//! Signals that `ZipLatestWith` waits for before a row can leave (`ZipLatestWithApply.scala.template:57-65`).

use super::LatestRow;

/// Mirrors `upstreamsToWait`, `waitingForTuple` and `staleTupleValues` of `ZipLatestWith`, and counts the
/// inputs whose `hasValue` is still false.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LatestInputs {
  empty_inputs: u8,
  upstreams_to_wait: u8,
  is_demanded: bool,
  is_stale: bool,
}

impl LatestInputs {
  /// Creates the state of a stage with `input_ports` inputs (`ZipLatestWithApply.scala.template:57-65`).
  #[must_use]
  pub const fn new(input_ports: u8) -> Self {
    Self { empty_inputs: input_ports, upstreams_to_wait: input_ports, is_demanded: false, is_stale: true }
  }

  /// Records an element, which `is_first` if its input had none before
  /// (`ZipLatestWithApply.scala.template:113-124`).
  #[must_use]
  pub const fn on_push(self, is_first: bool) -> (Self, LatestRow) {
    let empty_inputs = if is_first { self.empty_inputs - 1 } else { self.empty_inputs };
    Self { empty_inputs, upstreams_to_wait: self.upstreams_to_wait, is_demanded: self.is_demanded, is_stale: false }
      .row()
  }

  /// Records that downstream has asked (`ZipLatestWithApply.scala.template:75-86`).
  #[must_use]
  pub const fn on_pull(self) -> (Self, LatestRow) {
    Self {
      empty_inputs: self.empty_inputs,
      upstreams_to_wait: self.upstreams_to_wait,
      is_demanded: true,
      is_stale: self.is_stale,
    }
    .row()
  }

  /// Records that an input has completed. `None` means that the stage completes at once: the input never had
  /// a value, or the stage waits for no other input and downstream has seen the latest elements
  /// (`ZipLatestWithApply.scala.template:126-131`).
  #[must_use]
  pub const fn on_upstream_finish(self, has_value: bool, eager_complete: bool) -> Option<Self> {
    if !has_value {
      return None;
    }
    let upstreams_to_wait = if eager_complete { 0 } else { self.upstreams_to_wait - 1 };
    if upstreams_to_wait == 0 && self.is_stale {
      return None;
    }
    Some(Self {
      empty_inputs: self.empty_inputs,
      upstreams_to_wait,
      is_demanded: self.is_demanded,
      is_stale: self.is_stale,
    })
  }

  /// `pushOutput`, if a row is due (`ZipLatestWithApply.scala.template:95-100`).
  const fn row(self) -> (Self, LatestRow) {
    if !self.is_demanded || self.is_stale || self.empty_inputs > 0 {
      return (self, LatestRow::Waits);
    }
    let after = Self {
      empty_inputs: self.empty_inputs,
      upstreams_to_wait: self.upstreams_to_wait,
      is_demanded: false,
      is_stale: true,
    };
    if self.upstreams_to_wait == 0 {
      (after, LatestRow::LeavesLast)
    } else {
      (after, LatestRow::Leaves)
    }
  }
}
