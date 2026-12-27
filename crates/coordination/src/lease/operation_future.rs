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

//! The answer of a lease operation.

use alloc::boxed::Box;
use core::{future::Future, pin::Pin};

use super::LeaseError;

/// What a [`Lease`](super::Lease) operation answers. Like a Scala `Future` it borrows nothing from
/// the lease.
pub type LeaseFuture = Pin<Box<dyn Future<Output = Result<bool, LeaseError>> + Send>>;
