// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The error of a delivery controller whose consumer or producer is on another node.

use alloc::{format, string::String};
use core::{error, fmt};

use crate::actor_ref::ActorRef;

/// The failure of a delivery controller that was started with a consumer or a producer on
/// another node.
///
/// The messages between a controller and its consumer or producer are not sent again when they
/// are lost, so both must run on the same node. Pekko throws `IllegalArgumentException` with
/// the same text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NotLocalException {
  message: String,
}

impl NotLocalException {
  /// Fails when the address of `actor` has a host. The text says `Consumer` for a producer too,
  /// as in Pekko.
  pub(super) fn check<T>(actor: &ActorRef<T>) -> Result<(), Self> {
    if actor.path().root().address().has_global_scope() {
      Err(Self { message: format!("Consumer [{actor:?}] should be local.") })
    } else {
      Ok(())
    }
  }

  /// Returns the description of the failure.
  #[must_use]
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for NotLocalException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl error::Error for NotLocalException {}
