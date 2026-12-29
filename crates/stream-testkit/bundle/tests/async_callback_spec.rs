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

//! Port of `stream-tests/.../impl/fusing/AsyncCallbackSpec.scala` (`getAsyncCallback`, #1893).
//!
//! The original's `TestProbe` becomes a shared event log; the actor running the interpreter
//! becomes the probe, which delivers the callbacks' events when it settles.

extern crate fraktor_actor;

use std::{
  collections::BTreeSet,
  mem,
  sync::{Arc, Mutex},
  thread,
};

use fraktor_stream_kernel::{
  async_time::StageTimerRegistry,
  kernel::{
    attributes::Attributes,
    error::{StreamDetachedError, StreamError},
    operators::SourceStage,
    shape::{InletId, OutletId},
    stage::{
      callback::{AsyncCallback, AsyncFeedback},
      CreateContext, InHandler, OutHandler, StageContext, StageLogic,
    },
    traversal::NotUsed,
  },
};
use fraktor_stream_testkit::testkit::async_time::{AsyncTimeChain, AsyncTimeProbe};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Event {
  Started,
  Elem(i32),
  Message(String),
  Stopped,
}

#[derive(Debug, Clone)]
enum Msg {
  Text(String),
  Throw(String),
  FailTheStage,
}

type Log = Arc<Mutex<Vec<Event>>>;
type Slot = Arc<Mutex<Option<AsyncCallback<Msg>>>>;
type Early = Box<dyn FnOnce(&AsyncCallback<Msg>) + Send>;

struct Reschedule {
  callback: AsyncCallback<Reschedule>,
  remaining: usize,
}

struct ReschedulingSource(usize);

impl SourceStage for ReschedulingSource {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![], vec![out_conn]);
    let callback = logic.async_callback(|cx: &mut StageContext<'_>, mut input: Reschedule| {
      if input.remaining == 1 {
        cx.complete(OutletId::new(0));
      } else {
        input.remaining -= 1;
        input.callback.clone().invoke(input);
      }
      Ok(())
    });
    callback.invoke(Reschedule { callback: callback.clone(), remaining: self.0 });
    Ok((logic, NotUsed))
  }
}

#[test]
fn linear_probe_leaves_rescheduled_async_inputs_for_the_next_observation() {
  let source = ReschedulingSource(100_001);
  let (mut probe, _) = LinearStreamProbe::<(), ()>::from_source_stage(&source, vec![], &Attributes::none());

  probe.expect_no_message();
  probe.expect_complete();
}

fn text(message: impl Into<String>) -> Msg {
  Msg::Text(message.into())
}

fn record(log: &Log, event: Event) {
  log.lock().expect("log").push(event);
}

fn events(log: &Log) -> Vec<Event> {
  log.lock().expect("log").clone()
}

fn take_events(log: &Log) -> Vec<Event> {
  mem::take(&mut *log.lock().expect("log"))
}

struct PassThrough {
  log: Log,
}

impl InHandler for PassThrough {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let n: i32 = cx.grab(InletId::new(0))?;
    record(&self.log, Event::Elem(n));
    cx.push(OutletId::new(0), n).map_err(|e| StreamError::from_message(format!("{e:?}")))
  }
}

impl OutHandler for PassThrough {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(|e| StreamError::from_message(format!("{e:?}")))
  }
}

/// `AsyncCallbackGraphStage`: a pass-through stage whose callback reports to `log`, throws a
/// `Msg::Throw`, and fails the stage on `Msg::FailTheStage`; `early` runs during `createLogic`.
fn callback_stage(log: &Log, slot: &Slot, early: Option<Early>) -> impl FnOnce(AsyncTimeChain) -> AsyncTimeChain {
  let (log, slot) = (log.clone(), slot.clone());
  move |chain| {
    chain.via(move |_stage_id, in_conn, out_conn, _registry: &StageTimerRegistry| {
      let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
      let handler_log = log.clone();
      let callback = logic.async_callback(move |cx: &mut StageContext<'_>, msg: Msg| match msg {
        | Msg::Throw(message) => Err(StreamError::from_message(message)),
        | Msg::FailTheStage => {
          cx.fail_stage(StreamError::from_message("failing the stage"));
          Ok(())
        },
        | Msg::Text(message) => {
          record(&handler_log, Event::Message(message));
          Ok(())
        },
      });
      if let Some(early) = early {
        early(&callback);
      }
      let start_log = log.clone();
      logic.set_pre_start(move |_cx| {
        record(&start_log, Event::Started);
        Ok(())
      });
      let stop_log = log.clone();
      logic.set_post_stop(move || record(&stop_log, Event::Stopped));
      logic.set_in_handler(0, Box::new(PassThrough { log: log.clone() }));
      logic.set_out_handler(0, Box::new(PassThrough { log: log.clone() }));
      *slot.lock().expect("slot") = Some(callback);
      logic
    })
  }
}

fn callback_of(slot: &Slot) -> AsyncCallback<Msg> {
  slot.lock().expect("slot").clone().expect("materialized callback")
}

fn assert_done(feedback: &AsyncFeedback) {
  match feedback.value() {
    | Some(Ok(())) => {},
    | other => panic!("expected Done, got {other:?}"),
  }
}

fn assert_detached(feedback: &AsyncFeedback) {
  match feedback.value() {
    | Some(Err(error)) => assert!(error.downcast_ref::<StreamDetachedError>().is_some(), "{error}"),
    | other => panic!("expected StreamDetachedException, got {other:?}"),
  }
}

// The support for async callbacks must: invoke without feedback, happy path
#[test]
fn the_support_for_async_callbacks_must_invoke_without_feedback_happy_path() {
  let (log, slot) = (Log::default(), Slot::default());
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(callback_stage(&log, &slot, None));
  let callback = callback_of(&slot);
  assert_eq!(take_events(&log), vec![Event::Started]);
  probe.request(1).expect_request();
  for n in 0..=10 {
    let msg = format!("whatever{n}");
    callback.invoke(text(msg.clone()));
    probe.settle();
    assert_eq!(take_events(&log), vec![Event::Message(msg)]);
  }
  probe.send_complete().expect_complete();
  assert_eq!(take_events(&log), vec![Event::Stopped]);
}

// The support for async callbacks must: invoke with feedback, happy path
#[test]
fn the_support_for_async_callbacks_must_invoke_with_feedback_happy_path() {
  let (log, slot) = (Log::default(), Slot::default());
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(callback_stage(&log, &slot, None));
  let callback = callback_of(&slot);
  assert_eq!(take_events(&log), vec![Event::Started]);
  probe.request(1).expect_request();
  for n in 0..=10 {
    let msg = format!("whatever{n}");
    let feedback = callback.invoke_with_feedback(text(msg.clone()));
    assert_eq!(feedback.value().map(|r| r.is_ok()), None, "the feedback waits for the stage");
    probe.settle();
    assert_eq!(take_events(&log), vec![Event::Message(msg)]);
    assert_done(&feedback);
  }
  probe.send_complete().expect_complete();
  assert_eq!(take_events(&log), vec![Event::Stopped]);
}

// The support for async callbacks must: fail the feedback future if stage is stopped
#[test]
fn the_support_for_async_callbacks_must_fail_the_feedback_future_if_stage_is_stopped() {
  let (log, slot) = (Log::default(), Slot::default());
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(Vec::new(), callback_stage(&log, &slot, None));
  probe.request(1).expect_complete();
  assert_eq!(events(&log), vec![Event::Started, Event::Stopped]);
  let feedback = callback_of(&slot).invoke_with_feedback(text("whatever"));
  assert_detached(&feedback);
}

// The support for async callbacks must: invoke early
#[test]
fn the_support_for_async_callbacks_must_invoke_early() {
  let (log, slot) = (Log::default(), Slot::default());
  let early: Early = Box::new(|callback| callback.invoke(text("early")));
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(callback_stage(&log, &slot, Some(early)));
  callback_of(&slot).invoke(text("later"));
  probe.settle();
  assert_eq!(
    take_events(&log),
    vec![Event::Started, Event::Message("early".into()), Event::Message("later".into())],
    "and deliver in order"
  );
  probe.send_complete();
  assert_eq!(take_events(&log), vec![Event::Stopped]);
}

// The support for async callbacks must: invoke with feedback early
#[test]
fn the_support_for_async_callbacks_must_invoke_with_feedback_early() {
  let (log, slot) = (Log::default(), Slot::default());
  let early_feedback: Arc<Mutex<Option<AsyncFeedback>>> = Arc::default();
  let keep = early_feedback.clone();
  let early: Early = Box::new(move |callback| {
    *keep.lock().expect("early") = Some(callback.invoke_with_feedback(text("early")));
  });
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(callback_stage(&log, &slot, Some(early)));
  let later = callback_of(&slot).invoke_with_feedback(text("later"));
  probe.settle();
  assert_eq!(take_events(&log), vec![Event::Started, Event::Message("early".into()), Event::Message("later".into())]);
  assert_done(early_feedback.lock().expect("early").as_ref().expect("early feedback"));
  assert_done(&later);
  probe.send_complete();
  assert_eq!(take_events(&log), vec![Event::Stopped]);
}

// The support for async callbacks must: accept concurrent input
#[test]
fn the_support_for_async_callbacks_must_accept_concurrent_input() {
  let (log, slot) = (Log::default(), Slot::default());
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(callback_stage(&log, &slot, None));
  let callback = callback_of(&slot);
  let feedbacks: Vec<AsyncFeedback> = (1..=100)
    .map(|n| {
      let callback = callback.clone();
      thread::spawn(move || callback.invoke_with_feedback(text(n.to_string())))
    })
    .collect::<Vec<_>>()
    .into_iter()
    .map(|handle| handle.join().expect("invoker"))
    .collect();
  probe.settle();
  assert_eq!(feedbacks.len(), 100);
  feedbacks.iter().for_each(assert_done);
  let received = take_events(&log)
    .into_iter()
    .filter_map(|event| match event {
      | Event::Message(message) => Some(message),
      | _ => None,
    })
    .collect::<BTreeSet<_>>();
  assert_eq!(received.len(), 100);
  probe.send_complete();
  assert_eq!(take_events(&log), vec![Event::Stopped]);
}

// The support for async callbacks must: fail the feedback if the handler throws
#[test]
fn the_support_for_async_callbacks_must_fail_the_feedback_if_the_handler_throws() {
  let (log, slot) = (Log::default(), Slot::default());
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(callback_stage(&log, &slot, None));
  let callback = callback_of(&slot);
  let happy = callback.invoke_with_feedback(text("happy-case"));
  probe.settle();
  assert_done(&happy);
  assert!(take_events(&log).contains(&Event::Message("happy-case".into())));
  let feedback = callback.invoke_with_feedback(Msg::Throw("oh my gosh, whale of a wash!".into()));
  probe.settle();
  match feedback.value() {
    | Some(Err(error)) => assert_eq!(error.to_string(), "oh my gosh, whale of a wash!"),
    | other => panic!("expected the handler's failure, got {other:?}"),
  }
  probe.expect_cancellation();
}

// The support for async callbacks must: fail the feedback if the handler fails the stage
#[test]
fn the_support_for_async_callbacks_must_fail_the_feedback_if_the_handler_fails_the_stage() {
  let (log, slot) = (Log::default(), Slot::default());
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(Vec::new(), callback_stage(&log, &slot, None));
  probe.request(1).expect_complete();
  assert_eq!(events(&log), vec![Event::Started, Event::Stopped]);
  let feedback = callback_of(&slot).invoke_with_feedback(Msg::FailTheStage);
  assert_detached(&feedback);
}

struct Silent;

impl OutHandler for Silent {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl InHandler for Silent {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

// The support for async callbacks must: behave with multiple async callbacks
#[test]
fn the_support_for_async_callbacks_must_behave_with_multiple_async_callbacks() {
  // `ManyAsyncCallbacksStage`: eleven callbacks of one stage that never pulls its inlet.
  let received: Arc<Mutex<Vec<String>>> = Arc::default();
  let callbacks: Arc<Mutex<Vec<AsyncCallback<String>>>> = Arc::default();
  let (keep_received, keep_callbacks) = (received.clone(), callbacks.clone());
  let mut probe = AsyncTimeProbe::<i32, String>::manual(move |chain| {
    chain.via(move |_stage_id, in_conn, out_conn, _registry: &StageTimerRegistry| {
      let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
      let made: Vec<AsyncCallback<String>> = (0..=10)
        .map(|_| {
          let received = keep_received.clone();
          logic.async_callback(move |_cx: &mut StageContext<'_>, msg: String| {
            received.lock().expect("received").push(msg);
            Ok(())
          })
        })
        .collect();
      logic.set_in_handler(0, Box::new(Silent));
      logic.set_out_handler(0, Box::new(Silent));
      *keep_callbacks.lock().expect("callbacks") = made;
      logic
    })
  });
  let acbs = callbacks.lock().expect("callbacks").clone();
  let happy: Vec<AsyncFeedback> = acbs
    .iter()
    .map(|acb| {
      let acb = acb.clone();
      thread::spawn(move || acb.invoke_with_feedback("bö".to_string()))
    })
    .collect::<Vec<_>>()
    .into_iter()
    .map(|handle| handle.join().expect("invoker"))
    .collect();
  probe.settle();
  happy.iter().for_each(assert_done);
  assert_eq!(*received.lock().expect("received"), vec!["bö".to_string(); 11]);

  let (half, other_half) = acbs.split_at(4);
  let mut unhappy: Vec<AsyncFeedback> = half.iter().map(|acb| acb.invoke_with_feedback("ba".to_string())).collect();
  probe.cancel(); // cancel in the middle
  unhappy.extend(other_half.iter().map(|acb| acb.invoke_with_feedback("ba".to_string())));
  probe.settle();
  // All feedbacks are either completed or failed with StreamDetachedException.
  for feedback in &unhappy {
    match feedback.value() {
      | Some(Ok(())) => {},
      | Some(Err(error)) => assert!(error.downcast_ref::<StreamDetachedError>().is_some(), "{error}"),
      | None => panic!("every feedback completes"),
    }
  }
}
