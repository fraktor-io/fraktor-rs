// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::ThrowableDecision;
use crate::event::{LogEventKind, LoggedCause};

#[test]
fn only_an_error_or_a_warning_is_logged_with_its_cause() {
  for (kind, absent, no_cause, real) in [
    (LogEventKind::Error, false, false, true),
    (LogEventKind::Warning, false, true, true),
    (LogEventKind::Info, false, false, false),
    (LogEventKind::Debug, false, false, false),
  ] {
    assert_eq!(ThrowableDecision::has_throwable(kind, LoggedCause::Absent), absent);
    assert_eq!(ThrowableDecision::has_throwable(kind, LoggedCause::NoCause), no_cause);
    assert_eq!(ThrowableDecision::has_throwable(kind, LoggedCause::Real), real);
  }
}
