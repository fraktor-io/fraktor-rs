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

#![cfg(unix)]

use core::fmt;
use std::env;
use std::process::Command;
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, Setup};

const CHILD_ENV_KEY: &str = "FRAKTOR_SETTINGS_REDACTION_TEST_CHILD";

struct ProbeSetup {
  path_marker: String,
  env_marker: Option<String>,
}

impl fmt::Debug for ProbeSetup {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ProbeSetup").field("path_marker", &self.path_marker).field("env_marker", &self.env_marker).finish()
  }
}

impl Setup for ProbeSetup {}

fn exact_test_name(fn_name: &str) -> String {
  let module = module_path!();
  match module.split_once("::") {
    | Some((_, rest)) => format!("{rest}::{fn_name}"),
    | None => fn_name.to_string(),
  }
}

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

fn distinct_dummy_user(real_user: &str) -> String {
  let primary = "dummy-env-user-not-real";
  if !primary.contains(real_user) && !real_user.contains(primary) {
    return primary.to_string();
  }

  let target_len = real_user.len().saturating_add(1).max(8);
  let filler = ('a'..='z')
    .chain('A'..='Z')
    .chain('0'..='9')
    .chain(['_', '-', '.'])
    .chain((0x00A1u32..=0x024Fu32).filter_map(char::from_u32))
    .find(|&ch| !real_user.contains(ch))
    .expect("finite user name cannot contain all candidate characters");
  filler.to_string().repeat(target_len)
}

#[test]
fn settings_to_string_redacts_real_user_when_env_vars_removed() {
  if env::var_os(CHILD_ENV_KEY).is_some() {
    let real_user = expected_unix_user_name();
    let real_path = format!("/home/{real_user}/fraktor-config");
    let redacted_path = "/home/<username>/fraktor-config";
    let setup = ActorSystemSetup::empty().with_setup(ProbeSetup { path_marker: real_path.clone(), env_marker: None });
    let mut system = ActorSystem::with_setup("redaction-removed-env-test", Arc::new(ChannelBoundary::new()), setup);
    let rendered = system.settings().to_string();
    assert!(system.close().is_ok(), "failed to close ActorSystem");

    assert!(
      rendered.contains(redacted_path),
      "expected `{real_path}` to be redacted to `{redacted_path}`, got:\n{rendered}"
    );
    assert!(!rendered.contains(&real_path), "unredacted path `{real_path}` leaked in plaintext:\n{rendered}");
    return;
  }

  run_child_test("settings_to_string_redacts_real_user_when_env_vars_removed", |cmd| {
    cmd.env_remove("USER").env_remove("LOGNAME");
  });
}

#[test]
fn settings_to_string_redacts_real_user_not_dummy_env_user() {
  if env::var_os(CHILD_ENV_KEY).is_some() {
    let real_user = expected_unix_user_name();
    let dummy_user = env::var("USER").expect("child process must have dummy USER env var");
    let real_path = format!("/home/{real_user}/fraktor-config");
    let redacted_path = "/home/<username>/fraktor-config";
    let dummy_path = format!("/home/{dummy_user}/fraktor-dummy-config");
    let redacted_dummy_path = "/home/<username>/fraktor-dummy-config";
    let setup = ActorSystemSetup::empty()
      .with_setup(ProbeSetup { path_marker: real_path.clone(), env_marker: Some(dummy_path.clone()) });
    let mut system = ActorSystem::with_setup("redaction-dummy-env-test", Arc::new(ChannelBoundary::new()), setup);
    let rendered = system.settings().to_string();
    assert!(system.close().is_ok(), "failed to close ActorSystem");

    assert!(
      rendered.contains(redacted_path),
      "expected `{real_path}` to be redacted to `{redacted_path}`, got:\n{rendered}"
    );
    assert!(!rendered.contains(&real_path), "unredacted path `{real_path}` leaked in plaintext:\n{rendered}");
    assert!(
      rendered.contains(&dummy_path),
      "dummy env user path `{dummy_path}` must not be redacted, got:\n{rendered}"
    );
    assert!(
      !rendered.contains(redacted_dummy_path),
      "dummy env user path `{dummy_path}` was unexpectedly redacted to `{redacted_dummy_path}`, got:\n{rendered}"
    );
    return;
  }

  let real_user = expected_unix_user_name();
  let dummy_user = distinct_dummy_user(&real_user);
  run_child_test("settings_to_string_redacts_real_user_not_dummy_env_user", |cmd| {
    cmd.env("USER", &dummy_user).env("LOGNAME", &dummy_user);
  });
}
