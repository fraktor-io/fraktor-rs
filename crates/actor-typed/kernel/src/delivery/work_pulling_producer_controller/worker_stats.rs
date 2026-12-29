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

//! Information about the registered workers.

/// The answer to [`get_worker_stats`](super::WorkPullingProducerController::get_worker_stats)
/// (`WorkPullingProducerController.scala:150`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkerStats {
  /// Number of workers that the controller knows.
  pub number_of_workers: usize,
}
