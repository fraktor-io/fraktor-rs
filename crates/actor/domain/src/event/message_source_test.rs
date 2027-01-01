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

use super::MessageSource;
use crate::event::{LogEventKind, LoggedCause};

const KINDS: [LogEventKind; 4] = [LogEventKind::Error, LogEventKind::Warning, LogEventKind::Info, LogEventKind::Debug];
const CAUSES: [LoggedCause; 3] = [LoggedCause::Absent, LoggedCause::NoCause, LoggedCause::Real];

#[test]
fn a_message_of_the_event_is_logged_whatever_the_cause_is() {
  for kind in KINDS {
    for cause in CAUSES {
      for has_cause_message in [false, true] {
        assert_eq!(MessageSource::of(kind, cause, true, has_cause_message), MessageSource::Event);
      }
    }
  }
}

#[test]
fn a_missing_message_is_replaced_by_the_one_of_the_throwable() {
  use MessageSource::{Missing, NullArgument, Throwable};
  for (kind, sources) in [
    (LogEventKind::Error, [Missing, Missing, Throwable]),
    (LogEventKind::Warning, [Missing, Throwable, Throwable]),
    (LogEventKind::Info, [NullArgument; 3]),
    (LogEventKind::Debug, [NullArgument; 3]),
  ] {
    for (cause, source) in CAUSES.into_iter().zip(sources) {
      assert_eq!(MessageSource::of(kind, cause, false, true), source);
      let without = if source == Throwable { Missing } else { source };
      assert_eq!(MessageSource::of(kind, cause, false, false), without);
    }
  }
}
