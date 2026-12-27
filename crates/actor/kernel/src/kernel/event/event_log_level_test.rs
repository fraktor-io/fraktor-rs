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

use crate::kernel::actor::logging::{Debug, Error, Info, LogLevel, Warning};
use crate::kernel::event::{EventClass, EventLogLevel};

/// `Logging.classFor` (`event/Logging.scala:552-557`).
#[test]
fn each_level_names_the_class_of_its_events() {
  assert_eq!(EventLogLevel::Error.event_class(), EventClass::of::<Error>());
  assert_eq!(EventLogLevel::Warning.event_class(), EventClass::of::<Warning>());
  assert_eq!(EventLogLevel::Info.event_class(), EventClass::of::<Info>());
  assert_eq!(EventLogLevel::Debug.event_class(), EventClass::of::<Debug>());
}

#[test]
fn each_level_converts_to_the_setting_of_the_same_name() {
  assert_eq!(LogLevel::from(EventLogLevel::Error), LogLevel::Error);
  assert_eq!(LogLevel::from(EventLogLevel::Warning), LogLevel::Warning);
  assert_eq!(LogLevel::from(EventLogLevel::Info), LogLevel::Info);
  assert_eq!(LogLevel::from(EventLogLevel::Debug), LogLevel::Debug);
}
