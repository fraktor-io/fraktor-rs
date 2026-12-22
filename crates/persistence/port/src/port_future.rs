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

//! Target-specific mobility of persistence operations.

use core::future::Future;

/// An operation that can move between workers while it borrows its plugin.
///
/// Constructing the future must not start storage work. Begin on the first poll.
/// A pending operation must arrange a wake when it can make progress.
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown", not(target_feature = "atomics"))))]
pub trait PortFuture: Future + Send {}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown", not(target_feature = "atomics"))))]
impl<F: Future + Send> PortFuture for F {}

/// A browser-local operation that may capture non-`Send` state.
///
/// Constructing the future must not start storage work. Begin on the first poll.
/// A pending operation must arrange a wake when it can make progress.
#[cfg(all(target_arch = "wasm32", target_os = "unknown", not(target_feature = "atomics")))]
pub trait PortFuture: Future {}

#[cfg(all(target_arch = "wasm32", target_os = "unknown", not(target_feature = "atomics")))]
impl<F: Future> PortFuture for F {}
