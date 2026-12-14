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

//! Asynchronous data-access boundary used by the customer repository actor.

use std::{future::Future, pin::Pin};

use super::{Customer, Done};

/// Boxed future yielding `Ok(Done)` on success or an error description on failure.
pub type UpdateFuture = Pin<Box<dyn Future<Output = Result<Done, String>> + Send>>;

/// Asynchronous persistence abstraction mirroring Pekko's `CustomerDataAccess`.
pub trait CustomerDataAccess: Send + Sync {
  /// Persists `value` asynchronously and resolves with [`Done`] or an error reason.
  fn update(&self, value: Customer) -> UpdateFuture;
}
