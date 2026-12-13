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

//! The outcome of running a unit of work that may fail.

use alloc::boxed::Box;
use alloc::string::String;
use core::any::Any;

/// What running a piece of actor work produced.
///
/// Pekko catches the exception a failing actor throws and keeps it as the cause
/// of the failure it reports. The kernel cannot catch a panic, so the port asks
/// a [`FailureCatcher`](crate::supervision::FailureCatcher) to run the
/// work and to say whether it completed or failed. The failure carries a
/// message, which is the payload of the panic that the failing actor raised,
/// so an actor can report the cause of its own failure the way a test expects.
pub enum RunOutcome {
  /// The work completed without failing.
  Completed,
  /// The work failed, with the message that describes the failure.
  Failed {
    /// The message of the failure, or `None` when the work threw a value that
    /// carries no text: Pekko's `getMessage` is `null` there.
    message: Option<String>,
    /// The name of the type of the value the work threw, as
    /// `core::any::type_name` names it: the class of the original cause
    /// where Pekko's `getClass` would stand.
    cause_type: &'static str,
    /// The value the work threw, kept as the panic payload Pekko keeps as the
    /// cause of the failure, or `None` when the work failed without raising a
    /// panic.
    ///
    /// Mirrors `Failed(self, t, uid)`, which carries the thrown `Throwable`
    /// on to the parent: the payload is the value itself, so a subscriber can
    /// read it and its exact `TypeId` instead of only the name of its type.
    payload: Option<Box<dyn Any + Send>>,
  },
}
