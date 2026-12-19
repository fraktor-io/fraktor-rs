// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The effects a behavior under the behavior test kit performs, and their
//! payloads.
//!
//! Mirrors `org/apache/pekko/actor/testkit/typed/Effect.scala`.

mod ask_initiated;
#[expect(clippy::module_inception, reason = "type-file-name requires the child file to share its module name")]
mod effect;
mod message_adapter;
mod receive_timeout_set;
mod scheduled;
pub mod spawned;
mod timer_scheduled;
mod watched_with_erased;

pub use ask_initiated::AskInitiated;
pub use effect::Effect;
pub use message_adapter::MessageAdapter;
pub use receive_timeout_set::ReceiveTimeoutSet;
pub use scheduled::Scheduled;
pub use timer_scheduled::TimerScheduled;
pub use watched_with_erased::WatchedWithErased;
