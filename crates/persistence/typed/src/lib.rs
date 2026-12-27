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

//! Typed event sourcing: an aggregate runs Apache Pekko v2.0.0's four-phase persistence state
//! machine (`RequestingRecoveryPermit` -> `ReplayingSnapshot` -> `ReplayingEvents` -> `Running`)
//! on shared `/system` plugin actors through an [`EventSourcedEffector`] (#886, #947, #2797).

#![no_std]
#![deny(
  missing_docs,
  clippy::missing_safety_doc,
  clippy::missing_errors_doc,
  clippy::missing_panics_doc,
  clippy::doc_markdown
)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;

pub mod behavior;
mod effector_error;
mod event_adapter;
mod event_rejected_error;
mod event_sourced_effector;
mod event_sourced_effector_config;
mod internal;
mod journal_failure_error;
mod recovery_timed_out_error;
pub mod signal;
mod snapshot_adapter;
pub mod state;

pub use effector_error::EffectorError;
pub use event_adapter::EventAdapter;
pub use event_rejected_error::EventRejectedError;
pub use event_sourced_effector::EventSourcedEffector;
pub use event_sourced_effector_config::EventSourcedEffectorConfig;
pub use journal_failure_error::JournalFailureError;
pub use recovery_timed_out_error::RecoveryTimedOutError;
pub use snapshot_adapter::SnapshotAdapter;
