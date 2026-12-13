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

use super::LoggerInitVerdict;
use crate::event::LoggerInitReply;

#[test]
fn an_unexpected_reply_fails_initialization_without_a_timeout_warning() {
  let verdict = LoggerInitVerdict::decide(LoggerInitReply::Unexpected);
  assert!(matches!(verdict, LoggerInitVerdict::FailUnexpected));
  assert!(!verdict.should_start());
  assert!(!verdict.should_warn());
}

#[test]
fn an_ask_failure_has_its_own_verdict_without_a_timeout_warning() {
  let verdict = LoggerInitVerdict::decide(LoggerInitReply::AskFailed);
  assert!(matches!(verdict, LoggerInitVerdict::FailAsk));
  assert!(!verdict.should_start());
  assert!(!verdict.should_warn());
}
