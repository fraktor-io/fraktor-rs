// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The lease, its settings, its lookup and its health check.

pub mod config;
mod lease_error;
mod lease_health_check;
mod lease_settings;
mod lease_trait;
mod lease_usage_settings;
mod lost_callback;
mod operation_future;
mod ownership;
pub mod provider;
mod publisher;
mod timeout_settings;
mod timeout_settings_error;

pub use lease_error::LeaseError;
pub use lease_health_check::LeaseHealthCheck;
pub use lease_settings::LeaseSettings;
pub use lease_trait::Lease;
pub use lease_usage_settings::LeaseUsageSettings;
pub use lost_callback::LeaseLostCallback;
pub use operation_future::LeaseFuture;
pub use ownership::{can_acquire, holds_lease};
pub use timeout_settings::TimeoutSettings;
pub use timeout_settings_error::TimeoutSettingsError;
