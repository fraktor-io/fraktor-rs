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

//! Port of `stream-tests/.../scaladsl/TakeLastSinkSpec.scala`.
//!
//! `fail future when stream abruptly terminated` (`:86-93`) is not here: it fails because of #3612.

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  operators::basic_sources_sinks::{SinkValue, TakeLastSink},
};

use super::{from_materialization_spec::sink_of, stage_blueprint::await_result, stream_system::StreamSystem};

/// The buffer sizes of `TakeLastSinkSpec.scala:27-30`.
fn start() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"))
}

/// `Sink.takeLast(n)`.
fn take_last<T: Send + 'static>(n: usize) -> Sink<T, SinkValue<Vec<T>>> {
  sink_of(TakeLastSink::new(n))
}

/// `Await.result(Source(elements).runWith(Sink.takeLast(n)), remainingOrDefault)`.
fn last_of<T: Clone + Send + Sync + 'static>(elements: Vec<T>, n: usize) -> Vec<T> {
  let mat = start();
  await_result(&Source::from_vec(elements).run_with(&take_last(n), &mat).expect("the stream runs"))
}

/// Sink.takeLast must: return the last 3 elements (`TakeLastSinkSpec.scala:37-42`).
#[test]
fn return_the_last_3_elements() {
  assert_eq!(last_of((1..=6).collect(), 3), [4, 5, 6]);
}

/// Sink.takeLast must: return top three student based on GPA correctly (`TakeLastSinkSpec.scala:44-77`).
#[test]
fn return_top_three_student_based_on_gpa_correctly() {
  #[derive(Clone, Debug, PartialEq)]
  struct Student {
    name: &'static str,
    gpa: f64,
  }

  let mut students =
    [("Alison", 4.7), ("Adrian", 3.1), ("Alexis", 4.0), ("Benita", 2.1), ("Kendra", 4.2), ("Jerrie", 4.3)]
      .map(|(name, gpa)| Student { name, gpa });
  students.sort_by(|a, b| a.gpa.total_cmp(&b.gpa));

  assert_eq!(last_of(students.to_vec(), 3), students[3..]);
}

/// Sink.takeLast must: return the number of elements taken when the stream completes
/// (`TakeLastSinkSpec.scala:79-84`).
#[test]
fn return_the_number_of_elements_taken_when_the_stream_completes() {
  assert_eq!(last_of((1..=4).collect(), 5), [1, 2, 3, 4]);
}

/// Sink.takeLast must: yield empty seq for empty stream (`TakeLastSinkSpec.scala:95-99`).
#[test]
fn yield_empty_seq_for_empty_stream() {
  assert_eq!(last_of(Vec::<i32>::new(), 3), Vec::<i32>::new());
}

/// Sink.takeLast must: return the last element (`TakeLastSinkSpec.scala:101-106`).
#[test]
fn return_the_last_element() {
  assert_eq!(last_of((1..=4).collect(), 1), [4]);
}
