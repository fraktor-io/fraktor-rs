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
//!
//! The `FailureDetector` interface (`FailureDetector.scala:22-41`).

mod atomic_reference;
mod creation_leftovers;
mod deadline_failure_detector;
mod default_failure_detector_registry;
mod failure_detector_error;
mod failure_detector_registry;
pub mod phi_accrual_failure_detector;

pub use deadline_failure_detector::DeadlineFailureDetector;
pub use default_failure_detector_registry::DefaultFailureDetectorRegistry;
pub use failure_detector_error::FailureDetectorError;
pub use failure_detector_registry::FailureDetectorRegistry;

/// Registers heartbeat events of a monitored resource and decides its availability.
pub trait FailureDetector {
  /// Returns `true` if the resource is considered up and healthy, or `false` otherwise.
  fn is_available(&self) -> bool;

  /// Returns `true` once at least one heartbeat has been recorded.
  fn is_monitoring(&self) -> bool;

  /// Records a heartbeat arrival from the monitored resource.
  ///
  /// Threads may share a detector, which keeps its state consistent itself (`FailureDetector.scala:19-40`).
  fn heartbeat(&self);

  /// Tells the detector the name of the resource it monitors, for what it reports.
  ///
  /// A detector that reports nothing ignores it, as the ones in Pekko that do not extend
  /// `FailureDetectorWithAddress` (`FailureDetector.scala:43-49`).
  fn set_address(&mut self, _address: &str) {}
}
