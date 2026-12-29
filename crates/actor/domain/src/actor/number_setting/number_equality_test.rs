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

use super::{NumberEquality, NumberValue};

#[test]
fn a_number_and_a_text_are_different() {
  let (integer, double) = (Some(NumberValue::Integer(2)), Some(NumberValue::Double(2.0_f64.to_bits())));
  let other = Some(NumberValue::Double(2.5_f64.to_bits()));
  for (left, right, verdict) in [
    (integer, double, NumberEquality::Equal),
    (integer, other, NumberEquality::Different),
    (integer, None, NumberEquality::Different),
    (None, double, NumberEquality::Different),
    (None, None, NumberEquality::ByText),
  ] {
    assert_eq!(NumberEquality::decide(left, right), verdict, "{left:?} and {right:?}");
  }
}
