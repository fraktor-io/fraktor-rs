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

//! Every signal that a state-sourced aggregate hands to its signal handler.

use fraktor_actor_typed_kernel::behavior::Signal;

use super::DurableStateSignal;

/// A signal for the handler of
/// [`StateSourcedEffectorConfig::with_signal_handler`](super::StateSourcedEffectorConfig::with_signal_handler).
///
/// Pekko's `DurableStateSignal` extends `Signal`, so one handler receives both kinds
/// (`DurableStateBehavior.scala:119-127`).
#[derive(Clone, Debug)]
pub enum StateEffectorSignal {
  /// A signal of the actor, such as `PostStop` or `Terminated`.
  Actor(Signal),
  /// A notification about the recovery.
  DurableState(DurableStateSignal),
}
