// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Child-process integration tests for [`StdProcessExit`] (#549).

use std::env;
use std::io::{self, Write};
use std::process::Command;

use fraktor_actor_adaptor_std::StdProcessExit;
use fraktor_actor_port::ProcessExit;

const CHILD_EXIT_CODE_ENV: &str = "FRAKTOR_TEST_STD_PROCESS_EXIT_CODE";
const POST_EXIT_MARKER: &str = "STD_PROCESS_EXIT_DID_NOT_TERMINATE";

fn expected_status_code(exit_code: i32) -> i32 {
  #[cfg(unix)]
  {
    exit_code & 0xff
  }
  #[cfg(not(unix))]
  {
    exit_code
  }
}

#[test]
fn std_process_exit_exits_child_with_requested_status_code() {
  if let Ok(raw_code) = env::var(CHILD_EXIT_CODE_ENV) {
    let code: i32 = raw_code.parse().expect("child exit code env var must be a valid i32");
    let exit = StdProcessExit;
    exit.exit(code);
    io::stdout().write_all(POST_EXIT_MARKER.as_bytes()).expect("write post-exit marker");
    return;
  }

  let current_exe = env::current_exe().expect("current test executable path must resolve");
  for code in [0, 1, 17, 42, 125, -1] {
    let output = Command::new(&current_exe)
      .arg("--exact")
      .arg("std_process_exit_exits_child_with_requested_status_code")
      .arg("--nocapture")
      .env(CHILD_EXIT_CODE_ENV, code.to_string())
      .output()
      .expect("child process for StdProcessExit must spawn");
    assert_eq!(
      output.status.code(),
      Some(expected_status_code(code)),
      "StdProcessExit::exit({code}) returned unexpected status: {:?} (stderr: {})",
      output.status,
      String::from_utf8_lossy(&output.stderr),
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
      !stdout.contains(POST_EXIT_MARKER),
      "StdProcessExit::exit({code}) must terminate before reaching post-exit code",
    );
  }
}
