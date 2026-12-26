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

//! Operators that control a running stream from outside it (#1896, stage 8).
//!
//! Kill switches (`KillSwitch.scala`): a [`UniqueKillSwitch`] ends the one flow it was
//! materialized with, and a [`SharedKillSwitch`] ends every flow it handed out. The [`monitor`]
//! operators report how a stream ended.

pub mod monitor;
pub mod queue;

mod kill_switch;
mod kill_switch_handler;
mod kill_switch_outcome;
mod kill_switches;
mod shared_kill_switch;
mod shared_kill_switch_bidi;
mod shared_kill_switch_flow;
mod signal_core;
mod termination_listener;
mod termination_signal;
mod unique_kill_switch;
mod unique_kill_switch_bidi;
mod unique_kill_switch_flow;

pub use kill_switch::KillSwitch;
pub use kill_switch_outcome::KillSwitchOutcome;
pub use kill_switches::KillSwitches;
pub use shared_kill_switch::SharedKillSwitch;
pub use shared_kill_switch_bidi::SharedKillSwitchBidi;
pub use shared_kill_switch_flow::SharedKillSwitchFlow;
pub use termination_signal::TerminationSignal;
pub use unique_kill_switch::UniqueKillSwitch;
pub use unique_kill_switch_bidi::UniqueKillSwitchBidi;
pub use unique_kill_switch_flow::UniqueKillSwitchFlow;
