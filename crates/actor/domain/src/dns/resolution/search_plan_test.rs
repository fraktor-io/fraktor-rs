// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The order of the names of a search plan.

use super::SearchPlan;
use crate::dns::resolution::SearchCandidate::{self, Given, WithSearchDomain};

fn names(plan: SearchPlan) -> [Option<SearchCandidate>; 4] {
  [0, 1, 2, 3].map(|index| plan.candidate(index))
}

#[test]
fn a_name_with_enough_dots_comes_first() {
  assert_eq!(
    names(SearchPlan::new(2, 2, 2)),
    [Some(Given), Some(WithSearchDomain(0)), Some(WithSearchDomain(1)), None]
  );
}

#[test]
fn a_name_with_too_few_dots_comes_last() {
  assert_eq!(
    names(SearchPlan::new(1, 2, 2)),
    [Some(WithSearchDomain(0)), Some(WithSearchDomain(1)), Some(Given), None]
  );
}

#[test]
fn without_search_domains_only_the_given_name_is_left() {
  for dots in [0, 1, 2] {
    assert_eq!(names(SearchPlan::new(dots, 1, 0)), [Some(Given), None, None, None]);
  }
}

#[test]
fn every_name_has_enough_dots_for_a_threshold_of_zero_or_less() {
  for ndots in [0, -1, i32::MIN] {
    assert_eq!(SearchPlan::new(0, ndots, 1).candidate(0), Some(Given));
  }
}
