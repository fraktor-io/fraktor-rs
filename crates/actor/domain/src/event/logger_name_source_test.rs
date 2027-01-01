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

use super::LoggerNameSource;

#[test]
fn a_name_of_its_own_wins_over_the_class_and_the_class_over_the_source() {
  for (has_name, has_class, source) in [
    (true, true, LoggerNameSource::Explicit),
    (true, false, LoggerNameSource::Explicit),
    (false, true, LoggerNameSource::LogClass),
    (false, false, LoggerNameSource::LogSource),
  ] {
    assert_eq!(LoggerNameSource::of(has_name, has_class), source);
  }
}
