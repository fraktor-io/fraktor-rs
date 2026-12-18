// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
// testkit/src/test/scala/org/apache/pekko/testkit/metrics/FileDescriptorMetricSetSpec.scala
//
// The original cancels where the JVM has no `UnixOperatingSystemMXBean`. The
// port's gauges read the operating system directly and fail with
// `ErrorKind::Unsupported` where the platform has no reading; the case ends
// there without checking, as the original's `cancel` does.

use std::io::ErrorKind;

use fraktor_testkit::metrics_kit::file_descriptor::{FileDescriptorMetricSet, FileDescriptorValue};

#[test]
fn read_file_descriptor_counts_through_the_public_management_interface() {
  let gauges = FileDescriptorMetricSet::new().gauges();
  let gauge =
    |name: &str| gauges.iter().find(|(key, _)| *key == name).map(|(_, gauge)| gauge).expect("the gauge is in the set");

  let open = match gauge("file-descriptors.open").value() {
    | Ok(FileDescriptorValue::Open(count)) => count,
    | Err(error) if error.kind() == ErrorKind::Unsupported => return,
    | other => panic!("the open gauge reads a count, not {other:?}"),
  };
  let max = match gauge("file-descriptors.max").value() {
    | Ok(FileDescriptorValue::Max(limit)) => limit,
    | other => panic!("the max gauge reads a limit, not {other:?}"),
  };

  // The original also checks `open >= 0`, which an unsigned count always is.
  assert!(max >= open, "the limit {max} is at least the open count {open}");
}
