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

//! Typed event sourcing: an aggregate stays an ordinary typed behavior and persists its events
//! through an [`EventSourcedEffector`] (#886, #947).

#![no_std]
#![deny(missing_docs, clippy::missing_errors_doc, clippy::missing_panics_doc, clippy::doc_markdown)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;

mod effector_error;
mod event_adapter;
mod event_sourced_effector;
mod event_sourced_effector_config;
mod internal;

pub use effector_error::EffectorError;
pub use event_adapter::EventAdapter;
pub use event_sourced_effector::EventSourcedEffector;
pub use event_sourced_effector_config::EventSourcedEffectorConfig;
