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

//! Platform-independent actor path value semantics.

pub mod actor;
pub mod bytes;
pub mod collections;

mod done;
mod draw_count;
pub mod drop_one_by_one;
mod execution_host;
#[cfg(not(target_has_atomic = "64"))]
mod id_allocator;
mod quiet_drop;

#[cfg(test)]
mod tests;

pub mod dispatch;
pub mod event;
pub mod execution_context;
pub mod executor;
pub mod io;
pub mod message;
pub mod pattern;
pub mod routing;
pub mod runtime_setup;
pub mod serialization;
pub mod sync;
pub mod text;
pub mod timing;
mod user_slot;
mod user_value;

pub use done::Done;
#[doc(hidden)]
pub use execution_host::{catch_unwind, ignore_unwind};
pub use user_value::UserValue;
