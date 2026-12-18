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

//! The file descriptor gauges of the metrics kit and the values they read.
//!
//! Mirrors `org.apache.pekko.testkit.metrics.FileDescriptorMetricSet`.

mod file_descriptor_value;
mod gauge;
mod metric_set;

pub use file_descriptor_value::FileDescriptorValue;
pub use gauge::FileDescriptorGauge;
pub(crate) use gauge::{FileDescriptorGaugeKind, FileDescriptorReads};
pub use metric_set::FileDescriptorMetricSet;
