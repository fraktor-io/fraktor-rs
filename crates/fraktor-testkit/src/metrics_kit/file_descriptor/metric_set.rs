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

//! The set of the file descriptor gauges.

use crate::metrics_kit::{file_descriptor::FileDescriptorGauge, file_descriptor_gauge::FileDescriptorReads};

/// The three file descriptor gauges and the names they register under.
///
/// Mirrors `org.apache.pekko.testkit.metrics.FileDescriptorMetricSet`.
pub struct FileDescriptorMetricSet;

impl FileDescriptorMetricSet {
  /// Creates the set.
  pub fn new() -> Self {
    Self
  }

  /// Returns the gauges with the names the original registers them under,
  /// before the names are sanitized into registry keys.
  pub fn gauges(&self) -> [(&'static str, FileDescriptorGauge); 3] {
    Self::gauges_from(FileDescriptorReads::OS)
  }

  pub(super) fn gauges_from(reads: FileDescriptorReads) -> [(&'static str, FileDescriptorGauge); 3] {
    [
      ("file-descriptors.open", FileDescriptorGauge::open(reads)),
      ("file-descriptors.max", FileDescriptorGauge::max(reads)),
      ("file-descriptors.ratio", FileDescriptorGauge::ratio(reads)),
    ]
  }
}

impl Default for FileDescriptorMetricSet {
  fn default() -> Self {
    Self::new()
  }
}
