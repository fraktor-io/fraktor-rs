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

//! The face a state machine shows to a test that drives it from outside.
//!
//! A machine a test starts carries a shared handle ([`FsmHandle`]) that
//! the test reads its state through and sends control messages
//! ([`FsmControl`]) to, which is how the port gives `TestFSMRef` its
//! synchronous grip on the machine without handing out the actor itself.

mod control;
mod data_slot;
mod handle;
mod state_timer_record;
mod timer_kind;
mod timer_record;

pub use control::FsmControl;
pub(crate) use control::FsmSyncProbe;
pub(crate) use control::SyncSetState;
pub(crate) use control::SyncSetStateReply;
pub use data_slot::FsmDataSlot;
pub use handle::FsmDataCloner;
pub use handle::FsmHandle;
pub use state_timer_record::FsmStateTimerRecord;
pub use timer_kind::FsmTimerKind;
pub use timer_record::FsmTimerRecord;
