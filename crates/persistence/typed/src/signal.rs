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

//! Signals emitted by an [`EventSourcedEffector`](crate::EventSourcedEffector) across recovery,
//! persistence, snapshotting, and retention (`EventSourcedSignal.scala`).

mod deletion_target;
mod effector_signal;
mod event_sourced_signal;
mod snapshot_metadata;

pub use deletion_target::DeletionTarget;
pub use effector_signal::EffectorSignal;
pub use event_sourced_signal::EventSourcedSignal;
pub use snapshot_metadata::SnapshotMetadata;
