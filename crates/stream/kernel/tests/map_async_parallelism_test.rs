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

//! The parallelism of `mapAsync` and `mapAsyncUnordered` is a precondition
//! (`require(parallelism >= 1, "parallelism must be at least 1")`, `Ops.scala:1358`, `:1505`), so
//! a parallelism below one panics (`docs/guides/porting-and-design.md` §3.3).

extern crate fraktor_actor;

use std::future::ready;

use fraktor_stream_kernel::async_map::{map_async::MapAsyncStage, map_async_unordered::MapAsyncUnorderedStage};

#[test]
#[should_panic(expected = "parallelism must be at least 1")]
fn map_async_rejects_a_parallelism_below_one() {
  drop(MapAsyncStage::<i32, i32>::new(0, |n: i32| Ok(ready(Ok(n)))));
}

#[test]
#[should_panic(expected = "parallelism must be at least 1")]
fn map_async_unordered_rejects_a_parallelism_below_one() {
  drop(MapAsyncUnorderedStage::<i32, i32>::new(-1, |n: i32| Ok(ready(Ok(n)))));
}

#[test]
fn a_parallelism_of_one_is_accepted() {
  drop(MapAsyncStage::<i32, i32>::new(1, |n: i32| Ok(ready(Ok(n)))));
  drop(MapAsyncUnorderedStage::<i32, i32>::new(1, |n: i32| Ok(ready(Ok(n)))));
}
