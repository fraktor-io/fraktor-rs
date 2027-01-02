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

//! Port of `stream-tests/.../scaladsl/FlowDoOnCancelSpec.scala` (#1889).

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::traversal::NotUsed;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::{
    sink::{ForeachSink, SinkCompletion},
    DoOnCancelStage, FlowStage, MapStage,
  },
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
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

type Calls = Arc<Mutex<Vec<(Option<String>, bool)>>>;

fn do_on_cancel(calls: &Calls) -> Arc<dyn FlowStage<Mat = NotUsed>> {
  let calls = calls.clone();
  Arc::new(DoOnCancelStage::<i32>::new(move |cause, normal| {
    calls.lock().unwrap().push((cause.map(ToString::to_string), normal));
  }))
}

fn normal_calls(calls: &Calls) -> usize {
  calls.lock().unwrap().iter().filter(|(_, normal)| *normal).count()
}

/// `take(1)`: forwards the first element and completes the stage (stage 4D ports `take` itself).
///
/// `complete_stage` cancels upstream with the normal cause `None`; fraktor does not yet tell
/// `StageWasCompleted` apart from `NoMoreElementsNeeded`, so this case checks the normal path.
struct TakeOne;

struct TakeOneIn;

impl InHandler for TakeOneIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<i32>(InletId::new(0))?;
    cx.push(OutletId::new(0), elem).map_err(StreamError::from_protocol)?;
    cx.complete_stage();
    Ok(())
  }
}

struct PullIn;

impl OutHandler for PullIn {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }
}

impl FlowStage for TakeOne {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_in_handler(0, Box::new(TakeOneIn));
    logic.set_out_handler(0, Box::new(PullIn));
    Ok((logic, NotUsed))
  }
}

#[test]
fn be_invoked_once_on_normal_cancellation() {
  let calls: Calls = Arc::new(Mutex::new(Vec::new()));
  // `Sink.cancelled` cancels as soon as it starts.
  let mut probe = LinearStreamProbe::<i32, i32>::from_elements((1..=10).collect(), vec![do_on_cancel(&calls)]);
  probe.cancel(None);
  assert!(probe.upstream_cancelled(), "watchTermination sees the stream terminate");
  assert_eq!(normal_calls(&calls), 1);
  assert_eq!(calls.lock().unwrap().len(), 1);
}

#[test]
fn be_invoked_once_on_stream_completed() {
  let calls: Calls = Arc::new(Mutex::new(Vec::new()));
  let sink = ignore_sink::<i32>();
  let (_probe, outcome) = LinearStreamProbe::<i32, i32>::scripted_to_sink(
    (1..=10).map(Ok).collect(),
    vec![do_on_cancel(&calls), Arc::new(TakeOne)],
    &sink,
    &Attributes::none(),
  );
  assert_eq!(outcome_of(&outcome), Some(Ok(())));
  assert_eq!(normal_calls(&calls), 1);
  assert_eq!(calls.lock().unwrap().len(), 1);
}

#[test]
fn not_be_invoked_on_empty_source() {
  let calls: Calls = Arc::new(Mutex::new(Vec::new()));
  let sink = ignore_sink::<i32>();
  let (_probe, outcome) =
    LinearStreamProbe::<i32, i32>::scripted_to_sink(Vec::new(), vec![do_on_cancel(&calls)], &sink, &Attributes::none());
  assert_eq!(outcome_of(&outcome), Some(Ok(())));
  assert_eq!(normal_calls(&calls), 0);
  assert!(calls.lock().unwrap().is_empty(), "completion is not a cancellation");
}

#[test]
fn be_invoked_once_on_downstream_cancellation_with_no_more_elements_needed() {
  // `Source.never.via(doOnCancel)` behind `orElse(...).take(5)`: the never-completing branch is
  // cancelled with `NoMoreElementsNeeded` once `take` is satisfied.
  let calls: Calls = Arc::new(Mutex::new(Vec::new()));
  let mut probe = LinearStreamProbe::<i32, i32>::manual(vec![do_on_cancel(&calls)], &Attributes::none());
  probe.request(5).cancel(None);
  assert_eq!(*calls.lock().unwrap(), vec![(None, true)]);
}

#[test]
fn be_invoked_once_on_downstream_cancellation_on_failure() {
  let calls: Calls = Arc::new(Mutex::new(Vec::new()));
  let sink = ignore_sink::<i32>();
  let boom = MapStage::try_new(|x: i32| if x == 5 { Err(TestError("Boom!")) } else { Ok(x) });
  let (_probe, outcome) = LinearStreamProbe::<i32, i32>::scripted_to_sink(
    (1..=10).map(Ok).collect(),
    vec![do_on_cancel(&calls), Arc::new(boom)],
    &sink,
    &Attributes::none(),
  );
  let error = outcome.value().expect("the stream has ended").expect_err("the stream fails");
  assert_eq!(error.downcast_ref().map(|TestError(message)| *message), Some("Boom!"), "{error:?}");
  let calls = calls.lock().unwrap();
  assert_eq!(calls.len(), 1);
  assert!(!calls[0].1, "failure cancellation is not normal");
}

test_error!(TestError);
