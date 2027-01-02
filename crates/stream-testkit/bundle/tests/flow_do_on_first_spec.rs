// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/FlowDoOnFirstSpec.scala` (#1889).

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  panic::panic_any,
  sync::{
    atomic::{AtomicI32, Ordering},
    Arc,
  },
};

use fraktor_stream_kernel::kernel::traversal::NotUsed;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::{
    sink::{ForeachSink, SinkCompletion},
    DoOnFirstStage, FlowStage,
  },
  supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

macro_rules! test_error {
  ($name:ident) => {
    #[derive(Debug)]
    struct $name(&'static str);

    impl fmt::Display for $name {
      fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
      }
    }

    impl Error for $name {}
  };
}

/// `Sink.ignore`, which materializes the end of the stream.
fn ignore_sink<T: Send + 'static>() -> ForeachSink<T> {
  ForeachSink::new(drop)
}

fn outcome_of(outcome: &SinkCompletion) -> Option<Result<(), String>> {
  outcome.value().map(|end| end.map_err(|e| e.to_string()))
}

fn supervised(stage: DoOnFirstStage<i32>, decider: SupervisionDecider) -> Vec<Arc<dyn FlowStage<Mat = NotUsed>>> {
  vec![Arc::new(stage.with_attributes(Attributes::supervision_strategy(decider)))]
}

fn run_seq(n: i32, operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>>) -> Result<Vec<i32>, StreamError> {
  LinearStreamProbe::<i32, i32>::from_elements((1..=n).collect(), operators).run_to_seq()
}

#[test]
fn can_only_invoke_on_first() {
  let invoked = Arc::new(AtomicI32::new(0));
  let counter = invoked.clone();
  let sink = ignore_sink::<i32>();
  let stage = DoOnFirstStage::new(move |x: &i32| {
    counter.fetch_add(*x, Ordering::SeqCst);
  });
  let (_probe, outcome) = LinearStreamProbe::<i32, i32>::scripted_to_sink(
    (1..=10).map(Ok).collect(),
    vec![Arc::new(stage) as Arc<dyn FlowStage<Mat = NotUsed>>],
    &sink,
    &Attributes::none(),
  );
  assert_eq!(outcome_of(&outcome), Some(Ok(())));
  assert_eq!(invoked.load(Ordering::SeqCst), 1);
}

#[test]
fn will_not_invoke_on_empty_stream() {
  let invoked = Arc::new(AtomicI32::new(0));
  let counter = invoked.clone();
  let sink = ignore_sink::<i32>();
  let stage = DoOnFirstStage::new(move |x: &i32| {
    counter.fetch_add(*x, Ordering::SeqCst);
  });
  let (_probe, outcome) = LinearStreamProbe::<i32, i32>::scripted_to_sink(
    Vec::new(),
    vec![Arc::new(stage) as Arc<dyn FlowStage<Mat = NotUsed>>],
    &sink,
    &Attributes::none(),
  );
  assert_eq!(outcome_of(&outcome), Some(Ok(())));
  assert_eq!(invoked.load(Ordering::SeqCst), 0);
}

#[test]
fn fail_the_stream_when_f_throws_and_supervision_is_stop() {
  let ex = StreamError::from_error(TestError("doOnFirst-stop"));
  let thrown = ex.clone();
  let stage = DoOnFirstStage::new(move |_: &i32| panic_any(thrown.clone()));
  let error = run_seq(5, supervised(stage, SupervisionDecider::stopping())).unwrap_err();
  assert!(error.same_instance(&ex), "expected {ex:?}, got {error:?}");
}

#[test]
fn fail_the_stream_when_f_throws_and_no_supervision_attribute_is_set() {
  let ex = StreamError::from_error(TestError("doOnFirst-default"));
  let thrown = ex.clone();
  let stage = DoOnFirstStage::new(move |_: &i32| panic_any(thrown.clone()));
  let error = run_seq(5, vec![Arc::new(stage)]).unwrap_err();
  assert!(error.same_instance(&ex), "expected {ex:?}, got {error:?}");
}

#[test]
fn resume_drops_the_first_element_and_does_not_retry_f() {
  let count = Arc::new(AtomicI32::new(0));
  let counter = count.clone();
  let stage = DoOnFirstStage::try_new(move |_: &i32| {
    if counter.fetch_add(1, Ordering::SeqCst) + 1 == 1 {
      Err(TestError("doOnFirst-resume"))
    } else {
      Ok(())
    }
  });
  assert_eq!(run_seq(5, supervised(stage, SupervisionDecider::resuming())).unwrap(), vec![2, 3, 4, 5]);
  assert_eq!(count.load(Ordering::SeqCst), 1);
}

#[test]
fn restart_re_arms_so_f_is_retried_on_the_next_element() {
  let count = Arc::new(AtomicI32::new(0));
  let counter = count.clone();
  let stage = DoOnFirstStage::try_new(move |_: &i32| {
    counter.fetch_add(1, Ordering::SeqCst);
    Err(TestError("doOnFirst-restart"))
  });
  assert_eq!(run_seq(3, supervised(stage, SupervisionDecider::restarting())).unwrap(), Vec::<i32>::new());
  assert_eq!(count.load(Ordering::SeqCst), 3);
}

#[test]
fn restart_and_continue_with_pass_through_once_f_succeeds_on_retry() {
  let count = Arc::new(AtomicI32::new(0));
  let counter = count.clone();
  let stage = DoOnFirstStage::try_new(move |_: &i32| {
    if counter.fetch_add(1, Ordering::SeqCst) + 1 == 1 {
      Err(TestError("doOnFirst-restart-then-ok"))
    } else {
      Ok(())
    }
  });
  assert_eq!(run_seq(4, supervised(stage, SupervisionDecider::restarting())).unwrap(), vec![2, 3, 4]);
  assert_eq!(count.load(Ordering::SeqCst), 2);
}

test_error!(TestError);
