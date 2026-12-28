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

use super::ShutdownHookPolicy;

#[test]
fn should_register_system_hook_requires_both_flags() {
  assert!(ShutdownHookPolicy::should_register_system_hook(true, true));
  assert!(!ShutdownHookPolicy::should_register_system_hook(true, false));
  assert!(!ShutdownHookPolicy::should_register_system_hook(false, true));
  assert!(!ShutdownHookPolicy::should_register_system_hook(false, false));
}

#[test]
fn should_admit_user_hook_requires_unstarted_and_registry() {
  assert!(ShutdownHookPolicy::should_admit_user_hook(false, true));
  assert!(!ShutdownHookPolicy::should_admit_user_hook(true, true));
  assert!(!ShutdownHookPolicy::should_admit_user_hook(false, false));
  assert!(!ShutdownHookPolicy::should_admit_user_hook(true, false));
}

#[test]
fn should_cleanup_system_hook_requires_not_running_and_present() {
  assert!(ShutdownHookPolicy::should_cleanup_system_hook(false, true));
  assert!(!ShutdownHookPolicy::should_cleanup_system_hook(true, true));
  assert!(!ShutdownHookPolicy::should_cleanup_system_hook(false, false));
  assert!(!ShutdownHookPolicy::should_cleanup_system_hook(true, false));
}
