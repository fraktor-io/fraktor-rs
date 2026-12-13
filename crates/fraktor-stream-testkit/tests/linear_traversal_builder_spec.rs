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

//! Port of `stream-tests/.../impl/LinearTraversalBuilderSpec.scala` (#1888).

extern crate fraktor_actor;

use std::sync::{
  atomic::{AtomicU32, Ordering},
  Arc,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  materializer::StreamMaterializer,
  traversal::{Keep, MatValue, NotUsed, TraversalBuilder, TraversalStep},
};

#[test]
fn single_source_and_sink_linear_wiring() {
  let mat = StreamMaterializer::defaults();
  let mut b = TraversalBuilder::linear();
  b.push_atomic(1, 0, 1, |_| Ok(MatValue::new("src")));
  b.push_atomic(2, 1, 0, |_| Ok(MatValue::new("sink")));
  b.add_keep_left();
  b.complete().unwrap();
  let t = b.build_traversal().unwrap();
  assert_eq!(t.linear_default_offset(), -1);
  assert!(!t.is_rewired_first_to());
  let out = mat.materialize_traversal(&t).unwrap().downcast::<&'static str>().unwrap();
  assert_eq!(out, "src");
}

#[test]
fn linear_keep_left_right_both_none_and_custom_compose() {
  let mat = StreamMaterializer::defaults();

  // Keep.left
  let mut b_left = TraversalBuilder::linear();
  b_left.push_atomic(1, 0, 1, |_| Ok(MatValue::new(10u32)));
  b_left.push_atomic(2, 1, 0, |_| Ok(MatValue::new(20u32)));
  b_left.add_keep_left();
  b_left.complete().unwrap();
  assert_eq!(mat.materialize_traversal(&b_left.build_traversal().unwrap()).unwrap().downcast::<u32>().unwrap(), 10);

  // Keep.right
  let mut b_right = TraversalBuilder::linear();
  b_right.push_atomic(1, 0, 1, |_| Ok(MatValue::new(10u32)));
  b_right.push_atomic(2, 1, 0, |_| Ok(MatValue::new(20u32)));
  b_right.add_keep_right();
  b_right.complete().unwrap();
  assert_eq!(mat.materialize_traversal(&b_right.build_traversal().unwrap()).unwrap().downcast::<u32>().unwrap(), 20);

  // Keep.both
  let mut b_both = TraversalBuilder::linear();
  b_both.push_atomic(1, 0, 1, |_| Ok(MatValue::new(10u32)));
  b_both.push_atomic(2, 1, 0, |_| Ok(MatValue::new(20u32)));
  b_both.add_keep_both();
  b_both.complete().unwrap();
  let (l, r) =
    mat.materialize_traversal(&b_both.build_traversal().unwrap()).unwrap().downcast::<(MatValue, MatValue)>().unwrap();
  assert_eq!(Keep::both(l.downcast::<u32>().unwrap(), r.downcast::<u32>().unwrap()), (10, 20));

  // Keep.none
  let mut b_none = TraversalBuilder::linear();
  b_none.push_atomic(1, 0, 1, |_| Ok(MatValue::new(10u32)));
  b_none.push_atomic(2, 1, 0, |_| Ok(MatValue::new(20u32)));
  b_none.add_keep_none();
  b_none.complete().unwrap();
  assert_eq!(
    mat.materialize_traversal(&b_none.build_traversal().unwrap()).unwrap().downcast::<NotUsed>().unwrap(),
    NotUsed
  );

  // Custom reverse-order compose
  let mut b_custom = TraversalBuilder::linear();
  b_custom.push_atomic(1, 0, 1, |_| Ok(MatValue::new(String::from("left"))));
  b_custom.push_atomic(2, 1, 0, |_| Ok(MatValue::new(String::from("right"))));
  b_custom.add_custom_compose(|l, r| {
    let ls = l.downcast::<String>().unwrap();
    let rs = r.downcast::<String>().unwrap();
    Ok(MatValue::new(format!("{ls}-{rs}")))
  });
  b_custom.complete().unwrap();
  assert_eq!(
    mat.materialize_traversal(&b_custom.build_traversal().unwrap()).unwrap().downcast::<String>().unwrap(),
    "left-right"
  );
}

#[test]
fn linear_embedded_composite_rewires_first_input_offset() {
  let mut b = TraversalBuilder::linear();
  b.push_atomic(1, 1, 1, |_| Ok(MatValue::not_used()));
  b.rewire_first_to(2).unwrap();
  b.complete().unwrap();
  let t = b.build_traversal().unwrap();
  assert_eq!(t.linear_default_offset(), 2);
  assert!(t.is_rewired_first_to());
}

#[test]
fn linear_transform_mat_and_async_attributes_wrapping() {
  let mat = StreamMaterializer::defaults();
  let counter = Arc::new(AtomicU32::new(0));
  let c = counter.clone();
  let mut b = TraversalBuilder::linear();
  b.push_atomic(1, 0, 1, |_| Ok(MatValue::new(3u32)));
  b.transform_mat(move |v| {
    c.fetch_add(1, Ordering::SeqCst);
    let n = v.downcast::<u32>().unwrap();
    Ok(MatValue::new(n * 2))
  });
  b.set_attributes(Attributes::async_boundary());
  b.complete().unwrap();
  let t = b.build_traversal().unwrap();
  assert!(matches!(t.steps().first(), Some(TraversalStep::PushAttributes(_))));
  assert!(matches!(t.steps().get(1), Some(TraversalStep::EnterIsland(_))));
  let res = mat.materialize_traversal(&t).unwrap().downcast::<u32>().unwrap();
  assert_eq!(res, 6);
  assert_eq!(counter.load(Ordering::SeqCst), 1);
}
