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

//! Pure judgments of the stream's kill switches (#1896, stage 8B).
//!
//! The first-wins result of `TerminationSignal` and `UniqueKillSwitch`
//! (`KillSwitch.scala:167-233`): only the first `shutdown` or `abort` sets the result,
//! and a listener created after the result is set receives it at once.

mod listener_registration;
mod signal_kind;
mod termination_state;

pub use listener_registration::ListenerRegistration;
pub use signal_kind::SignalKind;
pub use termination_state::TerminationState;

#[cfg(test)]
#[path = "termination_signal_test.rs"]
mod tests;
