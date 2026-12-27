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

//! The standard output of the kernel's unit tests, which the test host keeps.

extern crate std;

use std::string::String;
use std::vec::Vec;

// `tools/kernel-test-host` defines the symbol. The kernel cannot name that crate
// (#1021), and links it as it links the execution host itself.
unsafe extern "Rust" {
  safe fn fraktor_kernel_test_host_capture_standard_out(body: &mut dyn FnMut()) -> Vec<String>;
}

/// Runs `body`, and returns the lines that the calling thread writes to the
/// standard output meanwhile.
pub(crate) fn capture_standard_out(mut body: impl FnMut()) -> Vec<String> {
  fraktor_kernel_test_host_capture_standard_out(&mut body)
}
