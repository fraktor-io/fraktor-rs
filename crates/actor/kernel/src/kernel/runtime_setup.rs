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

//! What an actor system runs on, and how its caller chooses it.

mod boundary_runtime_setup;
mod default_runtimes;
mod manual_runtime_required;
mod prepared_boundary;
mod runtime_source;

pub use boundary_runtime_setup::BoundaryRuntimeSetup;
#[cfg(not(any(target_os = "none", target_os = "unknown")))]
pub use default_runtimes::DEFAULT_RUNTIMES;
pub use manual_runtime_required::ManualRuntimeRequired;
pub use prepared_boundary::PreparedBoundary;
pub use runtime_source::RuntimeSource;
