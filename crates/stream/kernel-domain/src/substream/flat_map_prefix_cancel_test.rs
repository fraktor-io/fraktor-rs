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

use super::{FlatMapPrefixCancel, FlatMapPrefixDownstreamAction as Action, NestedCancelPolicy as Policy};

#[test]
fn a_materialized_flow_gets_the_cancellation() {
  for policy in [Policy::EagerCancellation, Policy::PropagateToNested] {
    for left in [0, 1, usize::MAX] {
      for pulled in [false, true] {
        assert_eq!(FlatMapPrefixCancel::new(true, left, pulled).on_downstream_finish(policy), Action::CancelSubSink);
      }
    }
  }
}

#[test]
fn eager_cancellation_never_materializes() {
  for left in [0, 1, usize::MAX] {
    for pulled in [false, true] {
      let action = FlatMapPrefixCancel::new(false, left, pulled).on_downstream_finish(Policy::EagerCancellation);
      assert_eq!(action, Action::FailNeverMaterializedAndCancel);
    }
  }
}

#[test]
fn a_deferred_cancellation_completes_the_prefix_first() {
  let reaction =
    |left, pulled| FlatMapPrefixCancel::new(false, left, pulled).on_downstream_finish(Policy::PropagateToNested);
  for left in [1, 2, usize::MAX] {
    assert_eq!(reaction(left, false), Action::DeferAndPull);
    assert_eq!(reaction(left, true), Action::DeferAndAwaitInput);
  }
  for pulled in [false, true] {
    assert_eq!(reaction(0, pulled), Action::DeferAndMaterializeNow);
  }
}
