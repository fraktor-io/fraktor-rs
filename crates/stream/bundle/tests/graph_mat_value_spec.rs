// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/GraphMatValueSpec.scala` (#1888).

use std::sync::{
  atomic::{AtomicU32, Ordering},
  Arc,
};

use fraktor_stream_kernel::kernel::{
  stage::StageLogic,
  traversal::{MatValue, NotUsed, TraversalBuilder},
};

use crate::support::{idle_stage, started_system};

#[test]
fn transform_side_effect_runs_even_when_result_is_discarded() {
  let (_system, mat) = started_system("GraphMatValueSpec");
  let side_effect = Arc::new(AtomicU32::new(0));
  let se = side_effect.clone();

  let mut b = TraversalBuilder::linear();
  b.push_atomic(1, 0, 1, idle_stage(1u32));
  b.transform_mat(move |v| {
    se.fetch_add(1, Ordering::SeqCst);
    Ok(v)
  });
  b.push_atomic(2, 1, 0, idle_stage(2u32));
  b.add_keep_none();
  b.complete().unwrap();

  let t = b.build_traversal().unwrap();
  assert_eq!(mat.materialize_traversal(&t).unwrap().downcast::<NotUsed>().unwrap(), NotUsed);
  assert_eq!(side_effect.load(Ordering::SeqCst), 1);
}

#[test]
fn reusable_traversal_materializes_independent_values() {
  let (_system, mat) = started_system("GraphMatValueSpec");
  let seq = Arc::new(AtomicU32::new(0));
  let s = seq;

  let mut b = TraversalBuilder::linear();
  b.push_atomic(1, 0, 0, move |ins, outs, _| {
    Ok((StageLogic::new(ins, outs), MatValue::new(s.fetch_add(1, Ordering::SeqCst) + 1)))
  });
  b.complete().unwrap();
  let t = b.build_traversal().unwrap();

  assert_eq!(mat.materialize_traversal(&t).unwrap().downcast::<u32>().unwrap(), 1);
  assert_eq!(mat.materialize_traversal(&t).unwrap().downcast::<u32>().unwrap(), 2);
}
