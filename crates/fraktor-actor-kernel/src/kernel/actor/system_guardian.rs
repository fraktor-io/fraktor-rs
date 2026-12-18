// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The messages of the system guardian's termination hooks.
//!
//! Mirrors the termination hook protocol of
//! `org.apache.pekko.actor.SystemGuardian` (`ActorRefProvider.scala`).

mod register_termination_hook;
mod termination_hook;
mod termination_hook_done;

pub use register_termination_hook::RegisterTerminationHook;
pub use termination_hook::TerminationHook;
pub use termination_hook_done::TerminationHookDone;
