// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Failure to run a mutable behavior owned by another actor.

use core::{error::Error, fmt};

/// A message or signal reached a mutable behavior through the wrong actor context.
///
/// Construct each actor's instance inside [`Behaviors::setup`](crate::behavior::Behaviors::setup).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WrongActorContextError;

impl fmt::Display for WrongActorContextError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("mutable behavior invoked with wrong ActorContext. Create each instance inside Behaviors::setup")
  }
}

impl Error for WrongActorContextError {}
