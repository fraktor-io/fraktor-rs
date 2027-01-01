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

//! Tests that a second panic would take down with the whole test process.

use std::{env, process::Command};

const IN_CHILD: &str = "FRAKTOR_LEFTOVER_DROP_CHILD";

/// Runs `body` of the test `name` in a child process of this binary, which must come to its end by
/// itself. `module` is the path of the module of the test.
pub(super) fn in_a_child_process(module: &str, name: &str, body: impl FnOnce()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let test = format!("{}::{name}", module.split_once("::").expect("a module of the binary").1);
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &test, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}
