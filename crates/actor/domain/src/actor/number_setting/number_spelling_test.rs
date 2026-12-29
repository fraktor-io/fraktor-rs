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

use super::NumberSpelling;

/// The types that the published config 1.4.9 jar reads. A spelling that starts like a number may still fail to be
/// one, such as `1e`, and its caller finds that out.
#[test]
fn a_number_starts_with_a_digit_or_a_minus_sign() {
  for (spelling, read) in [
    ("2", NumberSpelling::Integer),
    ("007", NumberSpelling::Integer),
    ("-0", NumberSpelling::Integer),
    ("9223372036854775808", NumberSpelling::Integer),
    ("1.50", NumberSpelling::Decimal),
    ("5.", NumberSpelling::Decimal),
    ("-.5", NumberSpelling::Decimal),
    ("1e2", NumberSpelling::Decimal),
    ("1E+3", NumberSpelling::Decimal),
    ("", NumberSpelling::Text),
    (".5", NumberSpelling::Text),
    ("+1.5", NumberSpelling::Text),
    ("e5", NumberSpelling::Text),
    ("NaN", NumberSpelling::Text),
    ("inf", NumberSpelling::Text),
    (" 1", NumberSpelling::Text),
  ] {
    assert_eq!(NumberSpelling::scan(spelling.as_bytes()), read, "{spelling}");
  }
}
