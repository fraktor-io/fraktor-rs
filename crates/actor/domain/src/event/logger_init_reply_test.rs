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

use super::LoggerInitReply;
use crate::event::LoggerInitVerdict;

#[test]
fn an_initialization_acknowledgement_starts_logging_without_warning() {
  let verdict = LoggerInitVerdict::decide(LoggerInitReply::LoggerInitialized);
  assert!(matches!(verdict, LoggerInitVerdict::Start));
  assert!(verdict.should_start());
  assert!(!verdict.should_warn());
}

#[test]
fn a_missing_reply_warns_without_starting_logging() {
  let verdict = LoggerInitVerdict::decide(LoggerInitReply::TimedOut);
  assert!(matches!(verdict, LoggerInitVerdict::FailWithWarning));
  assert!(!verdict.should_start());
  assert!(verdict.should_warn());
}
