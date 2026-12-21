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

//! Deterministic fault-injection definitions and manual wake gates for persistence tests.

mod durable_state_fault;
mod journal_fault;
mod snapshot_fault;
mod wake_gate;

pub use durable_state_fault::DurableStateFault;
pub use journal_fault::JournalFault;
pub use snapshot_fault::SnapshotFault;
pub(crate) use wake_gate::GateRegistration;
pub use wake_gate::WakeGate;
