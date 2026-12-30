// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/FlowCollectTypeSpec.scala` (Pekko v2.0.0).
//!
//! A supertype of Pekko is a trait object here: `Box<dyn Fruit>` for `Fruit`, and `Box<dyn Any + Send>` for `Any`.
//! Neither is `Clone`, so the sources are made of the functions that create the elements.

extern crate fraktor_actor;

use std::any::Any;

use fraktor_stream_kernel::kernel::dsl::{Flow, Sink, Source};

use super::{stage_blueprint::await_some, stream_system::StreamSystem};

/// `sealed class Fruit` (`FlowCollectTypeSpec.scala:21`).
pub(crate) trait Fruit: Any + Send {
  fn name(&self) -> &'static str;
}

/// `class Orange extends Fruit` (`FlowCollectTypeSpec.scala:22-23`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Orange;

/// `class Apple extends Fruit` (`FlowCollectTypeSpec.scala:24-25`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Apple;

impl Fruit for Orange {
  fn name(&self) -> &'static str {
    "Orange"
  }
}

impl Fruit for Apple {
  fn name(&self) -> &'static str {
    "Apple"
  }
}

impl From<Box<dyn Fruit>> for Box<dyn Any + Send> {
  fn from(fruit: Box<dyn Fruit>) -> Self {
    fruit
  }
}

/// `Source(List(Orange, Apple, Apple, Orange))` (`FlowCollectTypeSpec.scala:30`).
pub(crate) fn fruit() -> Source<Box<dyn Fruit>> {
  let orange: fn() -> Box<dyn Fruit> = || Box::new(Orange);
  let apple: fn() -> Box<dyn Fruit> = || Box::new(Apple);
  Source::from_vec(vec![orange, apple, apple, orange])
    .via(Flow::from_function(|create: fn() -> Box<dyn Fruit>| create()))
}

/// `source.runWith(Sink.seq).futureValue`, for elements that need not be `Clone`.
pub(crate) fn seq_of<T: Send + 'static>(source: Source<T>) -> Vec<T> {
  let system = StreamSystem::start();
  let value = source.run_with(&Sink::seq(), &system).expect("the stream runs");
  await_some("the elements", || value.take_value()).expect("the stream completes")
}

/// A CollectType must: collectType with references (`FlowCollectTypeSpec.scala:29-38`).
#[test]
fn collect_type_with_references() {
  let fruit = fruit();

  let apples = seq_of(fruit.clone().collect_type::<Apple>());
  assert_eq!(apples, [Apple, Apple]);
  let oranges = seq_of(fruit.clone().collect_type::<Orange>());
  assert_eq!(oranges, [Orange, Orange]);
  let all = seq_of(fruit.collect_type::<Box<dyn Fruit>>());
  assert_eq!(all.iter().map(|fruit| fruit.name()).collect::<Vec<_>>(), ["Orange", "Apple", "Apple", "Orange"]);
}

/// A CollectType must: collectType with primitives (`FlowCollectTypeSpec.scala:40-49`).
#[test]
fn collect_type_with_primitives() {
  let create: Vec<fn() -> Box<dyn Any + Send>> =
    vec![|| Box::new(1_i32), || Box::new(2_i32), || Box::new(3_i32), || Box::new(1.5_f64)];
  let numbers = Source::from_vec(create).via(Flow::from_function(|create: fn() -> Box<dyn Any + Send>| create()));

  let integers = seq_of(numbers.clone().collect_type::<i32>());
  assert_eq!(integers, [1, 2, 3]);
  let doubles = seq_of(numbers.clone().collect_type::<f64>());
  assert_eq!(doubles, [1.5]);
  let all = seq_of(numbers.collect_type::<Box<dyn Any + Send>>());
  let (integers, doubles): (Vec<_>, Vec<_>) =
    all.iter().map(|number| (number.downcast_ref::<i32>(), number.downcast_ref::<f64>())).unzip();
  assert_eq!(integers, [Some(&1), Some(&2), Some(&3), None]);
  assert_eq!(doubles, [None, None, None, Some(&1.5)]);
}
