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

//! The parallelism of `mapAsync`, `mapAsyncUnordered`, `mapAsyncPartitioned` and `Sink.foreachAsync` is a precondition
//! (`require(parallelism >= 1, "parallelism must be at least 1")`, `Ops.scala:1357`, `:1505`,
//! `MapAsyncPartitioned.scala:77`), so building a stage or a sink with a parallelism below one returns an
//! [`IllegalArgumentError`] (`docs/guides/porting-and-design.md` §3.3).

extern crate fraktor_actor;

use std::future::ready;

use fraktor_stream_kernel::kernel::{
  async_map::{
    map_async::MapAsyncStage,
    map_async_partitioned::{MapAsyncPartitionedStage, PartitionOrder},
    map_async_unordered::MapAsyncUnorderedStage,
  },
  dsl::Sink,
  error::StreamError,
  io::IllegalArgumentError,
  operators::sink::SinkCompletion,
};

const BELOW_ONE: [i32; 3] = [0, -1, i32::MIN];

fn assert_rejected<S>(built: Result<S, StreamError>) {
  let error = built.map(drop).unwrap_err();
  let cause = error.downcast_ref::<IllegalArgumentError>().expect("an IllegalArgumentError was expected");
  assert_eq!(cause.to_string(), "requirement failed: parallelism must be at least 1");
}

fn map_async(parallelism: i32) -> Result<MapAsyncStage<i32, i32>, StreamError> {
  MapAsyncStage::new(parallelism, |n: i32| Ok(ready(Ok(n))))
}

fn map_async_optional(parallelism: i32) -> Result<MapAsyncStage<i32, i32>, StreamError> {
  MapAsyncStage::new_optional(parallelism, |n: i32| Ok(ready(Ok(Some(n)))))
}

fn map_async_unordered(parallelism: i32) -> Result<MapAsyncUnorderedStage<i32, i32>, StreamError> {
  MapAsyncUnorderedStage::new(parallelism, |n: i32| Ok(ready(Ok(n))))
}

fn map_async_unordered_optional(parallelism: i32) -> Result<MapAsyncUnorderedStage<i32, i32>, StreamError> {
  MapAsyncUnorderedStage::new_optional(parallelism, |n: i32| Ok(ready(Ok(Some(n)))))
}

fn map_async_partitioned(
  parallelism: i32,
  order: PartitionOrder,
) -> Result<MapAsyncPartitionedStage<i32, i32, i32>, StreamError> {
  MapAsyncPartitionedStage::new(parallelism, order, |n: &i32| Ok(*n), |n, _| Ok(ready(Ok(Some(n)))))
}

fn foreach_async(parallelism: i32) -> Result<Sink<i32, SinkCompletion>, StreamError> {
  Sink::foreach_async(parallelism, |_: i32| Ok(ready(Ok(()))))
}

#[test]
fn map_async_rejects_a_parallelism_below_one() {
  for parallelism in BELOW_ONE {
    assert_rejected(map_async(parallelism));
    assert_rejected(map_async_optional(parallelism));
  }
}

#[test]
fn map_async_unordered_rejects_a_parallelism_below_one() {
  for parallelism in BELOW_ONE {
    assert_rejected(map_async_unordered(parallelism));
    assert_rejected(map_async_unordered_optional(parallelism));
  }
}

#[test]
fn map_async_partitioned_rejects_a_parallelism_below_one() {
  for parallelism in BELOW_ONE {
    assert_rejected(map_async_partitioned(parallelism, PartitionOrder::Ordered));
    assert_rejected(map_async_partitioned(parallelism, PartitionOrder::Unordered));
  }
}

#[test]
fn foreach_async_rejects_a_parallelism_below_one() {
  for parallelism in BELOW_ONE {
    assert_rejected(foreach_async(parallelism));
  }
}

#[test]
fn a_parallelism_of_one_is_accepted() {
  assert!(map_async(1).is_ok());
  assert!(map_async_optional(1).is_ok());
  assert!(map_async_unordered(1).is_ok());
  assert!(map_async_unordered_optional(1).is_ok());
  assert!(map_async_partitioned(1, PartitionOrder::Ordered).is_ok());
  assert!(map_async_partitioned(1, PartitionOrder::Unordered).is_ok());
  assert!(foreach_async(1).is_ok());
}
