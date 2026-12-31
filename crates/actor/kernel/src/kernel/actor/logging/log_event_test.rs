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

use crate::kernel::actor::logging::{empty_mdc, Error, LogEvent, LogLevel, Mdc};

struct NamedCause {
  level: LogLevel,
  cause_name: Option<&'static str>,
  mdc: Mdc,
}

impl LogEvent for NamedCause {
  fn level(&self) -> LogLevel {
    self.level
  }

  fn log_source(&self) -> &str {
    "source"
  }

  fn log_class(&self) -> i32 {
    0
  }

  fn message(&self) -> Option<&str> {
    None
  }

  fn mdc(&self) -> &Mdc {
    &self.mdc
  }

  fn cause_name(&self) -> Option<&str> {
    self.cause_name
  }
}

#[test]
fn the_level_and_the_name_of_the_cause_tell_whether_an_event_has_a_throwable() {
  for (level, no_cause, real) in [
    (LogLevel::Off, false, false),
    (LogLevel::Error, false, true),
    (LogLevel::Warning, true, true),
    (LogLevel::Info, false, false),
    (LogLevel::Debug, false, false),
  ] {
    for (cause_name, expected) in
      [(None, false), (Some(Error::NO_CAUSE_NAME), no_cause), (Some("IllegalStateException"), real)]
    {
      let event = NamedCause { level, cause_name, mdc: empty_mdc() };
      assert_eq!(event.has_throwable(), expected, "{level:?}, {cause_name:?}");
    }
  }
}
