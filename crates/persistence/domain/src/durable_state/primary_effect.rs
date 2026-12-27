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

//! The first part of an effect (`EffectImpl.scala:70-92`).

/// What a command handler decides, before any side effect. `S` is the new state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrimaryEffect<S> {
  /// Store a new state.
  Persist(S),
  /// Delete the stored state.
  Delete,
  /// Store nothing.
  PersistNothing,
  /// Report the command as unhandled.
  Unhandled,
  /// Keep the command for a later turn.
  Stash,
}
