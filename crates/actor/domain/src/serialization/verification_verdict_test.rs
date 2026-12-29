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

//! All messages and serializers.

use super::VerificationVerdict;

#[test]
fn a_marker_or_an_exempt_name_lets_a_message_pass() {
  assert_eq!(VerificationVerdict::of_message(false, false), VerificationVerdict::RoundTrip);
  for (marked, exempt_name) in [(true, false), (false, true), (true, true)] {
    assert_eq!(VerificationVerdict::of_message(marked, exempt_name), VerificationVerdict::AsItIs);
  }
}

#[test]
fn only_a_disabled_java_serializer_that_nobody_is_warned_of_lets_a_message_pass() {
  assert_eq!(VerificationVerdict::of_serializer(true, false), VerificationVerdict::AsItIs);
  for (disabled_java, java_due) in [(false, false), (false, true), (true, true)] {
    assert_eq!(VerificationVerdict::of_serializer(disabled_java, java_due), VerificationVerdict::RoundTrip);
  }
}
