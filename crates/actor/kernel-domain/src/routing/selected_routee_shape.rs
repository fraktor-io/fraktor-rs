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

//! Structural shape of a destination selected by a router.

/// A selection without the actor references needed for delivery.
///
/// Apache Pekko v2.0.0 `Router.scala:55-62,71-99,128-143` distinguishes a
/// single `NoRoutee` from a group with no members. Ownership is a Rust
/// detail and does not change that distinction.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum SelectedRouteeShape {
  /// No destination was selected (`SelectedRoutee::None`).
  Absent,
  /// One borrowed destination (`SelectedRoutee::One`).
  Borrowed {
    /// `true` when the borrowed routee is `Routee::NoRoutee`, `false` for any
    /// concrete routee.
    is_no_routee: bool,
  },
  /// One owned destination (`SelectedRoutee::Owned`).
  Owned {
    /// `true` when the owned routee is `Routee::NoRoutee`, `false` for any
    /// concrete routee.
    is_no_routee: bool,
  },
  /// A borrowed slice of `len` destinations (`SelectedRoutee::Several`).
  Several {
    /// Number of routees in the borrowed slice (`0` for an empty group).
    len: usize,
  },
}
