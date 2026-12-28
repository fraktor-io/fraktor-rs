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

use super::MergeShape::{self, DelayedMerge, Object, Scalar, Substitution};

const SHAPES: [MergeShape; 4] = [Scalar, Object, Substitution, DelayedMerge];

#[test]
fn only_a_resolved_value_that_is_no_object_hides_the_values_below_it() {
  for lowest in SHAPES.map(Some).into_iter().chain([None]) {
    assert!(Scalar.hides_fallback(lowest), "{lowest:?}");
    assert!(!Object.hides_fallback(lowest), "{lowest:?}");
    assert!(!Substitution.hides_fallback(lowest), "{lowest:?}");
  }
}

#[test]
fn a_delayed_merge_hides_the_values_below_it_when_its_lowest_value_does() {
  let hiding = SHAPES.map(|lowest| DelayedMerge.hides_fallback(Some(lowest)));
  assert_eq!(hiding, [true, false, false, false]);
  assert!(!DelayedMerge.hides_fallback(None));
}
