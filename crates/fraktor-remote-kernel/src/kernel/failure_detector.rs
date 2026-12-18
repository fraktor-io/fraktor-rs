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

//! Remote failure detectors and their per-resource registry (`FailureDetector.scala`,
//! `DeadlineFailureDetector.scala`, `PhiAccrualFailureDetector.scala`,
//! `DefaultFailureDetectorRegistry.scala`).

mod deadline_failure_detector;
mod detector;
mod error;
pub mod phi_accrual_failure_detector;
mod registry;

pub use deadline_failure_detector::DeadlineFailureDetector;
pub use detector::FailureDetector;
pub use error::FailureDetectorError;
pub use registry::FailureDetectorRegistry;
