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

//! Splits an effect into its store call and the fate of its command.

use super::{CommandDisposition, PrimaryEffect, StoreOperation};

/// What the host does for a [`PrimaryEffect`], before the side effects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EffectPlan<S> {
  /// The call that the side effects wait for.
  pub store: StoreOperation<S>,
  /// Where the command goes.
  pub command: CommandDisposition,
}

impl<S> EffectPlan<S> {
  /// Plans `effect` (`Running.scala:237-262`).
  #[must_use]
  pub fn of(effect: PrimaryEffect<S>) -> Self {
    match effect {
      | PrimaryEffect::Persist(state) => {
        Self { store: StoreOperation::Upsert(state), command: CommandDisposition::Consumed }
      },
      | PrimaryEffect::Delete => Self { store: StoreOperation::Delete, command: CommandDisposition::Consumed },
      | PrimaryEffect::PersistNothing => Self { store: StoreOperation::Nothing, command: CommandDisposition::Consumed },
      | PrimaryEffect::Unhandled => Self { store: StoreOperation::Nothing, command: CommandDisposition::Unhandled },
      | PrimaryEffect::Stash => Self { store: StoreOperation::Nothing, command: CommandDisposition::Stashed },
    }
  }
}
