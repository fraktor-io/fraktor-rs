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

use alloc::vec;

use super::{
  DecompressionBudget,
  DecompressionStep::{self, Continue, Exceeded},
};

fn after(max: i64, chunks: &[u64]) -> DecompressionStep {
  let start = Continue(DecompressionBudget::new(max));
  chunks.iter().fold(start, |step, chunk| match step {
    | Continue(budget) => budget.step(*chunk),
    | Exceeded => Exceeded,
  })
}

#[test]
fn exactly_the_maximum_fits_and_one_more_does_not() {
  let max = i64::MAX as u64;
  for (limit, chunks, fits) in [
    (0, vec![0], true),
    (0, vec![1], false),
    (1024, vec![1024], true),
    (1024, vec![1025], false),
    (8192, vec![4096, 4096], true),
    (8191, vec![4096, 4096], false),
    (i64::MAX, vec![max], true),
    (i64::MAX, vec![max, 1], false),
    (i64::MAX, vec![max, u64::MAX], false),
  ] {
    assert_eq!(matches!(after(limit, &chunks), Continue(_)), fits, "{chunks:?} against {limit}");
  }
}

#[test]
fn a_negative_maximum_is_no_limit() {
  for max in [-1, i64::MIN] {
    assert!(matches!(after(max, &[u64::MAX, u64::MAX]), Continue(_)), "{max}");
  }
}
