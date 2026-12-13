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

#[cfg(any(unix, windows))]
use std::env;
#[cfg(any(unix, windows))]
use std::process::Command;

#[cfg(any(unix, windows))]
const CHILD_ENV_KEY: &str = "FRAKTOR_PROCESS_USER_TEST_CHILD";

#[cfg(any(unix, windows))]
fn exact_test_name(fn_name: &str) -> String {
  let module = module_path!();
  match module.split_once("::") {
    | Some((_, rest)) => format!("{rest}::{fn_name}"),
    | None => fn_name.to_string(),
  }
}

#[cfg(any(unix, windows))]
fn run_child_test(fn_name: &str, configure: impl FnOnce(&mut Command)) {
  let exe = env::current_exe().expect("failed to locate current test executable");
  let mut cmd = Command::new(exe);
  cmd.arg("--exact").arg(exact_test_name(fn_name)).arg("--nocapture").env(CHILD_ENV_KEY, "1");
  configure(&mut cmd);

  let output = cmd.output().expect("failed to execute isolated child test");
  let stdout = String::from_utf8_lossy(&output.stdout);
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(
    output.status.success(),
    "child test `{fn_name}` failed (status: {:?})\nstdout:\n{stdout}\nstderr:\n{stderr}",
    output.status
  );
  assert!(
    stdout.contains("1 passed"),
    "child test `{fn_name}` did not execute expected single test\nstdout:\n{stdout}\nstderr:\n{stderr}"
  );
}

#[cfg(unix)]
fn expected_unix_user_name() -> String {
  let output = Command::new("id").arg("-un").output().expect("failed to execute `id -un`");
  assert!(output.status.success(), "`id -un` failed with status: {:?}", output.status);
  let name = String::from_utf8(output.stdout)
    .expect("`id -un` output was not valid UTF-8")
    .trim_end_matches(['\r', '\n'])
    .to_string();
  assert!(!name.is_empty(), "`id -un` returned an empty user name");
  name
}

#[cfg(unix)]
#[test]
fn user_name_matches_os_real_user() {
  let expected = expected_unix_user_name();
  assert_eq!(super::user_name(), Some(expected));
}

#[cfg(unix)]
#[test]
fn user_name_ignores_removed_env_vars() {
  if env::var_os(CHILD_ENV_KEY).is_some() {
    let expected = expected_unix_user_name();
    assert_eq!(super::user_name(), Some(expected));
    return;
  }

  run_child_test("user_name_ignores_removed_env_vars", |cmd| {
    cmd.env_remove("USER").env_remove("LOGNAME");
  });
}

#[cfg(unix)]
#[test]
fn user_name_ignores_overridden_env_vars() {
  if env::var_os(CHILD_ENV_KEY).is_some() {
    let expected = expected_unix_user_name();
    assert_eq!(super::user_name(), Some(expected));
    return;
  }

  run_child_test("user_name_ignores_overridden_env_vars", |cmd| {
    cmd.env("USER", "dummy-env-user-not-real").env("LOGNAME", "dummy-env-user-not-real");
  });
}

#[cfg(windows)]
#[test]
fn user_name_returns_non_empty_username_env() {
  const EXPECTED_ENV_USER: &str = "fraktor-test-win-user";

  if env::var_os(CHILD_ENV_KEY).is_some() {
    assert_eq!(super::user_name(), Some(EXPECTED_ENV_USER.to_string()));
    return;
  }

  run_child_test("user_name_returns_non_empty_username_env", |cmd| {
    cmd.env("USERNAME", EXPECTED_ENV_USER);
  });
}

#[cfg(windows)]
#[test]
fn user_name_falls_back_to_win32_when_username_unset() {
  if env::var_os(CHILD_ENV_KEY).is_some() {
    let actual = super::user_name().expect("Windows user_name() must return Some");
    assert!(!actual.is_empty(), "Win32 GetUserNameW fallback returned empty string");
    assert_ne!(actual, "unknown", "Win32 GetUserNameW fallback unexpectedly failed");
    return;
  }

  run_child_test("user_name_falls_back_to_win32_when_username_unset", |cmd| {
    cmd.env_remove("USERNAME");
  });
}

#[cfg(windows)]
#[test]
fn user_name_falls_back_to_win32_when_username_empty() {
  if env::var_os(CHILD_ENV_KEY).is_some() {
    let actual = super::user_name().expect("Windows user_name() must return Some");
    assert!(!actual.is_empty(), "Win32 GetUserNameW fallback returned empty string");
    assert_ne!(actual, "unknown", "Win32 GetUserNameW fallback unexpectedly failed");
    return;
  }

  run_child_test("user_name_falls_back_to_win32_when_username_empty", |cmd| {
    cmd.env("USERNAME", "");
  });
}

#[cfg(not(any(unix, windows)))]
#[test]
fn user_name_returns_none_on_unsupported_platform() {
  assert_eq!(super::user_name(), None);
}
