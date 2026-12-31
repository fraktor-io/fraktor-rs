// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Tests that a panic can abort, each in a process of its own.

use std::{env, process::Command};

const IN_CHILD: &str = "FRAKTOR_TEST_IN_CHILD";

/// Runs `body`, which is the test `name` of `module`, in a child process of this binary, and fails
/// when it ends with an error.
pub(crate) fn run(module: &str, name: &str, body: impl FnOnce()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let (_, module) = module.split_once("::").expect("a module of the test binary");
  let child = Command::new(env::current_exe().expect("the path of the test binary"))
    .args(["--exact", &format!("{module}::{name}"), "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("run the test binary");
  let errors = String::from_utf8_lossy(&child.stderr);
  assert!(child.status.success(), "{name} ended with {}: {errors}", child.status);
  let output = String::from_utf8_lossy(&child.stdout);
  assert!(output.contains("1 passed"), "the child ran no test: {output}");
}
