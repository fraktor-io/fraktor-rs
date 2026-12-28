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

//! Lifecycle phases and the full command stash of a typed persistence effector
//! (`ReplayingEvents.scala:228-236`, `Running.scala:731-765`, `StashManagement.scala:43-72`).

mod effector_lifecycle;
mod stash_overflow_strategy;
mod typed_stash_overflow_outcome;
mod typed_stash_overflow_strategy;
mod unknown_typed_stash_strategy;

#[cfg(test)]
#[path = "effector_test.rs"]
mod tests;

pub use effector_lifecycle::EffectorLifecycle;
pub use stash_overflow_strategy::StashOverflowStrategy;
pub use typed_stash_overflow_outcome::{decide_typed_stash_overflow, TypedStashOverflowOutcome};
pub use typed_stash_overflow_strategy::TypedStashOverflowStrategy;
pub use unknown_typed_stash_strategy::UnknownTypedStashStrategy;
