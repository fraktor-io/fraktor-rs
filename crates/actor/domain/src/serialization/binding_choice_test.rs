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

//! Every number of bindings and every way they relate.

use super::super::BindingCandidates::{self, Ambiguous, Nothing, Unique};
use super::BindingChoice::{self, First, FirstNotJava, FirstNotJavaOfSeveral, NoBinding, OnlyJava};

#[test]
fn one_binding_is_unique_and_more_need_a_reason() {
  for (count, most_specific, same, expected) in [
    (0, true, true, Nothing),
    (1, false, false, Unique),
    (2, true, false, Unique),
    (2, false, true, Unique),
    (2, false, false, Ambiguous),
    (usize::MAX, false, false, Ambiguous),
  ] {
    assert_eq!(BindingCandidates::of(count, most_specific, same), expected, "{count} {most_specific} {same}");
  }
}

#[test]
fn a_java_serializer_counts_only_without_another_choice() {
  for not_java in [Nothing, Unique, Ambiguous] {
    assert_eq!(BindingChoice::decide(Nothing, not_java), NoBinding);
    assert_eq!(BindingChoice::decide(Unique, not_java), First);
  }
  assert_eq!(BindingChoice::decide(Ambiguous, Nothing), OnlyJava);
  assert_eq!(BindingChoice::decide(Ambiguous, Unique), FirstNotJava);
  assert_eq!(BindingChoice::decide(Ambiguous, Ambiguous), FirstNotJavaOfSeveral);
}
