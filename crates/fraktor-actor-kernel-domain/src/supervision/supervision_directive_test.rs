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

use super::SupervisionDirective;

#[test]
fn only_restart_consumes_budget_and_falls_back_to_stop_when_denied() {
  assert!(!SupervisionDirective::Resume.consumes_restart_budget());
  assert!(SupervisionDirective::Restart.consumes_restart_budget());
  assert!(!SupervisionDirective::Stop.consumes_restart_budget());
  assert!(!SupervisionDirective::Escalate.consumes_restart_budget());

  assert_eq!(SupervisionDirective::Restart.resolve_with_permission(true), SupervisionDirective::Restart);
  assert_eq!(SupervisionDirective::Restart.resolve_with_permission(false), SupervisionDirective::Stop);
  assert_eq!(SupervisionDirective::Resume.resolve_with_permission(false), SupervisionDirective::Resume);
  assert_eq!(SupervisionDirective::Stop.resolve_with_permission(true), SupervisionDirective::Stop);
  assert_eq!(SupervisionDirective::Escalate.resolve_with_permission(false), SupervisionDirective::Escalate);
}

#[test]
fn local_log_levels_match_pekko_log_failure() {
  assert!(SupervisionDirective::Resume.publishes_local_log());
  assert!(SupervisionDirective::Resume.is_warning_log());
  assert!(!SupervisionDirective::Resume.is_error_log());

  assert!(SupervisionDirective::Restart.publishes_local_log());
  assert!(!SupervisionDirective::Restart.is_warning_log());
  assert!(SupervisionDirective::Restart.is_error_log());

  assert!(SupervisionDirective::Stop.publishes_local_log());
  assert!(!SupervisionDirective::Stop.is_warning_log());
  assert!(SupervisionDirective::Stop.is_error_log());

  assert!(!SupervisionDirective::Escalate.publishes_local_log());
  assert!(!SupervisionDirective::Escalate.is_warning_log());
  assert!(!SupervisionDirective::Escalate.is_error_log());
}
