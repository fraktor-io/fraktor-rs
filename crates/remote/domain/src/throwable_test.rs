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

use super::{ReceivedCause, ReceivedClass, ThrowableVerdict};

const CAUSES: [ReceivedCause; 3] = [ReceivedCause::Absent, ReceivedCause::Unreadable, ReceivedCause::Failure];

const fn bound(takes_text: bool, takes_cause: bool) -> ReceivedClass {
  ReceivedClass::Bound { takes_text, takes_cause }
}

#[test]
fn a_class_that_no_serializer_can_write_is_never_rebuilt() {
  for cause in CAUSES {
    assert_eq!(ThrowableVerdict::of(ReceivedClass::Unknown, cause), ThrowableVerdict::ReplacedUnderItsName);
    assert_eq!(ThrowableVerdict::of(ReceivedClass::Unbound, cause), ThrowableVerdict::ReplacedUnderItsName);
    assert_eq!(ThrowableVerdict::of(ReceivedClass::JavaDisabled, cause), ThrowableVerdict::ReplacedUnderNoName);
  }
}

#[test]
fn a_bound_class_is_rebuilt_by_the_constructor_for_what_arrived() {
  for other in [false, true] {
    assert_eq!(ThrowableVerdict::of(bound(true, other), ReceivedCause::Absent), ThrowableVerdict::Rebuilt);
    assert_eq!(ThrowableVerdict::of(bound(other, true), ReceivedCause::Failure), ThrowableVerdict::RebuiltWithCause);
  }
}

#[test]
fn a_bound_class_without_the_constructor_is_replaced() {
  let replaced = ThrowableVerdict::ReplacedUnderItsName;
  for other in [false, true] {
    assert_eq!(ThrowableVerdict::of(bound(false, other), ReceivedCause::Absent), replaced);
    assert_eq!(ThrowableVerdict::of(bound(other, false), ReceivedCause::Failure), replaced);
    assert_eq!(ThrowableVerdict::of(bound(true, other), ReceivedCause::Unreadable), replaced);
  }
}
