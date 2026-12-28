// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  time::Duration,
};

use fraktor_actor_typed_kernel::behavior::Behaviors;

use super::ActorTestKit;
use crate::test_kit_settings::TestKitSettings;

#[test]
fn shutdown_timeout_emits_diagnostic_and_actor_tree_without_panicking_when_throwing_disabled() {
  let settings = TestKitSettings::new()
    .with_default_actor_system_shutdown_timeout(Duration::ZERO)
    .with_throw_on_shutdown_timeout(false);
  let mut kit = ActorTestKit::with_settings("ShutdownTimeoutNoThrow", settings);
  let _actor = kit.spawn(Behaviors::ignore::<()>());

  let mut diagnostics = Vec::new();
  kit.shutdown_test_kit_with_report(|message| diagnostics.push(message.to_owned()));

  assert_eq!(diagnostics.len(), 1, "shutdown timeout must emit exactly one diagnostic");
  let message = &diagnostics[0];
  assert!(
    message.contains("Failed to stop [ShutdownTimeoutNoThrow] within [0ns]"),
    "diagnostic must name system and timeout: {message}"
  );
  assert!(message.contains("/user"), "diagnostic must include /user in actor tree: {message}");
  assert!(message.contains("/system"), "diagnostic must include /system in actor tree: {message}");

  // Calling the public entry point also completes without panicking.
  let mut kit2 = ActorTestKit::with_settings("ShutdownTimeoutNoThrowPublic", settings);
  let _actor2 = kit2.spawn(Behaviors::ignore::<()>());
  kit2.shutdown_test_kit();
}

#[test]
fn shutdown_timeout_panics_with_diagnostic_and_actor_tree_when_throwing_enabled() {
  let settings = TestKitSettings::new()
    .with_default_actor_system_shutdown_timeout(Duration::ZERO)
    .with_throw_on_shutdown_timeout(true);
  let mut kit = ActorTestKit::with_settings("ShutdownTimeoutThrow", settings);
  let _actor = kit.spawn(Behaviors::ignore::<()>());

  let payload = catch_unwind(AssertUnwindSafe(|| {
    kit.shutdown_test_kit();
  }))
  .expect_err("shutdown timeout must panic when throw_on_shutdown_timeout is true");
  let message = payload
    .downcast_ref::<String>()
    .cloned()
    .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
    .unwrap_or_default();
  assert!(
    message.contains("Failed to stop [ShutdownTimeoutThrow] within [0ns]"),
    "panic message must name system and timeout: {message}"
  );
  assert!(message.contains("/user"), "panic message must include /user in actor tree: {message}");
  assert!(message.contains("/system"), "panic message must include /system in actor tree: {message}");
}

#[test]
fn clean_shutdown_is_silent_when_throwing_disabled() {
  let settings = TestKitSettings::new().with_throw_on_shutdown_timeout(false);
  let mut kit = ActorTestKit::with_settings("CleanShutdownNoThrow", settings);
  let _actor = kit.spawn(Behaviors::ignore::<()>());

  let mut diagnostics = Vec::new();
  kit.shutdown_test_kit_with_report(|message| diagnostics.push(message.to_owned()));

  assert!(diagnostics.is_empty(), "clean shutdown must remain silent: {diagnostics:?}");
  assert!(kit.system().classic().is_terminated(), "system must be terminated after clean shutdown");
}
