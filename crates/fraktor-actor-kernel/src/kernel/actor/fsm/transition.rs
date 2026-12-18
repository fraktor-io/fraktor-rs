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

//! A report of one transition of a state machine.

use crate::kernel::actor::actor_ref::ActorRef;

/// A report of one transition, sent to every listener.
///
/// Mirrors `FSM.Transition`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Transition<S> {
  /// The machine that sent the report.
  pub fsm: ActorRef,
  /// The state the machine left.
  pub from: S,
  /// The state the machine entered.
  pub to: S,
}
