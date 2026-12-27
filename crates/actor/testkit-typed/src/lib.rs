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

//! Test kits for typed actors.
//!
//! Mirrors Pekko's actor-testkit-typed module.

#![deny(missing_docs, clippy::missing_errors_doc, clippy::missing_panics_doc, clippy::missing_safety_doc)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

pub mod actor_test_kit;
pub mod behavior_test_kit;
mod fishing_outcome;
pub mod logging_test_kit;
mod manual_time;
mod system_driver;
mod system_name_scrubbing;
mod test_error;
mod test_kit_settings;
pub mod test_probe;

pub use fishing_outcome::FishingOutcome;
pub use manual_time::ManualTime;
pub use test_error::TestError;
pub use test_kit_settings::TestKitSettings;
