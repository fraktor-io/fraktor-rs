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

//! What a caller does when it finds the executor of a dispatcher being made.

/// What a caller that asks for the executor does while another call of the
/// factory makes it.
///
/// Pekko's `LazyExecutorServiceDelegate` makes the executor in a `lazy val`
/// (`Dispatcher.scala:52-53`), whose monitor blocks every other caller until
/// it is made. A host that cannot block a caller, or cannot tell its
/// execution contexts apart, has no such monitor: its caller makes an
/// executor of its own, and the one installed second is shut down unused.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum CreationJoin {
  /// The caller is the context making the executor, called back from the
  /// factory: waiting would wait for itself.
  Refuse,
  /// Block until the creation ends, then ask again.
  Wait,
  /// Make an executor without waiting; the first installed is kept.
  Race,
}

impl CreationJoin {
  /// Decides for a caller in execution context `caller` who finds the
  /// executor being made by `owner`, on a host that can block a caller when
  /// `can_block`. A context is `None` when the host cannot name it.
  #[must_use]
  pub fn of(owner: Option<usize>, caller: Option<usize>, can_block: bool) -> Self {
    match (owner, caller) {
      | (_, None) => Self::Race,
      | (Some(owner), Some(caller)) if owner == caller => Self::Refuse,
      | _ if can_block => Self::Wait,
      | _ => Self::Race,
    }
  }
}
