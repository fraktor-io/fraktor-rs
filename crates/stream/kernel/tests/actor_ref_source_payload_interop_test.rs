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

//! Payload types, ordering and demand at the actor source boundary.

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share helpers and each uses only a part of them")]
mod support {
  mod actor_probe;
  mod test_system;
  mod test_time;

  pub(super) use actor_probe::ActorProbe;
  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::{
  mem,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem},
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefBackpressureSource, ActorRefSource, CompletionMatcher, CompletionStrategy, FailureMatcher},
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{FlowStage, MapStage, OverflowStrategy},
  shape::InletId,
  stage::{CreateContext, InHandler, MaterializationEnv, StageContext, StageLogic},
};
use support::{ActorProbe, TestSystem};

const IN: InletId = InletId::new(0);
const EVENT_LIMIT: usize = 10_000;
const TEXT: &str = "not an integer";
const ACK: &str = "ack";

struct TextElement(String);
struct Finish;

struct CountClones(Arc<AtomicUsize>);

impl Clone for CountClones {
  fn clone(&self) -> Self {
    self.0.fetch_add(1, Ordering::SeqCst);
    Self(self.0.clone())
  }
}

#[derive(Debug, PartialEq, Eq)]
enum Event {
  Text(String),
  BorrowedString(String, usize),
  Number(i32),
  Complete,
  Error(String),
}

struct UntypedDownstream(Arc<Mutex<Vec<Event>>>);

impl InHandler for UntypedDownstream {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let event = cx
      .grab_with(IN, |value| {
        if let Some(text) = value.downcast_ref::<TextElement>() {
          Event::Text(text.0.clone())
        } else if let Some(text) = value.downcast_ref::<String>() {
          Event::BorrowedString(text.clone(), text.as_ptr() as usize)
        } else {
          Event::Number(*value.downcast_ref::<i32>().expect("the original payload type"))
        }
      })
      .expect("pushed element");
    self.0.lock().expect("events").push(event);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("events").push(Event::Complete);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("events").push(Event::Error(error.to_string()));
    Ok(())
  }
}

struct Probe {
  system: ActorSystem,
  producer: ActorProbe,
  source: ActorRef,
  interpreter: GraphInterpreter,
  sink: usize,
  events: Arc<Mutex<Vec<Event>>>,
}

impl Probe {
  fn new(backpressure: bool, typed_map_calls: Option<Arc<AtomicUsize>>) -> Self {
    let (mut system, supervisor) = TestSystem::start("ActorRefSourcePayloadInterop");
    let producer = ActorProbe::new(&mut system);
    let completion = CompletionMatcher::new(|message| message.is::<Finish>().then_some(CompletionStrategy::Draining));
    let failure = FailureMatcher::empty();
    let attrs = Attributes::none();
    let (source_logic, source) = if backpressure {
      ActorRefBackpressureSource::<i32>::new(None, Message::new(ACK), completion, failure)
        .create_logic(0, &attrs, &supervisor)
        .expect("stage actor")
    } else {
      ActorRefSource::<i32>::new(completion, failure, 2, OverflowStrategy::Fail)
        .try_create_logic(0, &attrs, &supervisor)
        .expect("register source")
    };
    let mut stages = vec![source_logic];
    let mut connections = vec![Connection::new(Some((0, 0)), Some((1, 0)))];
    if let Some(calls) = typed_map_calls {
      let map = MapStage::new(move |value: i32| {
        calls.fetch_add(1, Ordering::SeqCst);
        value + 1
      });
      let env = MaterializationEnv::empty();
      stages.push(map.create_logic_and_materialized_value(0, 1, &CreateContext::new(&attrs, &env)).unwrap().0);
      connections.push(Connection::new(Some((1, 0)), Some((2, 0))));
    }
    let sink = stages.len();
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut downstream = StageLogic::new(vec![sink - 1], vec![]);
    downstream.set_in_handler(0, Box::new(UntypedDownstream(events.clone())));
    stages.push(downstream);
    let mut interpreter = GraphInterpreter::new(stages, connections).with_supervisor(supervisor);
    interpreter.init();
    let mut probe = Self { system, producer, source, interpreter, sink, events };
    probe.drive();
    probe
  }

  fn tell(&self, message: impl Send + Sync + 'static) {
    self.source.tell(message, self.producer.reference());
  }

  fn tell_text(&self, shared: bool) -> Option<Message> {
    let message = Message::new(TextElement(String::from(TEXT)));
    if shared {
      self.tell(message.clone());
      Some(message)
    } else {
      self.tell(message);
      None
    }
  }

  fn request(&mut self) {
    self.drive();
    self.interpreter.with_stage_context(self.sink, |cx| cx.pull(IN).expect("downstream demand"));
    self.drive();
  }

  fn drive(&mut self) {
    loop {
      self.system.run_until_idle();
      let inputs = self.interpreter.run_async_inputs(usize::MAX, EVENT_LIMIT);
      let events = self.interpreter.execute(EVENT_LIMIT);
      if inputs == 0 && events == 0 {
        return;
      }
    }
  }

  fn observe(&mut self) -> (Vec<Event>, usize) {
    self.drive();
    let mut acks = 0;
    while let Some(message) = self.producer.receive(Duration::ZERO) {
      assert_eq!(message.downcast_ref::<&str>(), Some(&ACK));
      acks += 1;
    }
    (mem::take(&mut self.events.lock().expect("events")), acks)
  }
}

#[test]
fn untyped_downstream_reads_the_original_type_in_send_order() {
  for backpressure in [false, true] {
    for demand_first in [false, true] {
      for shared in [false, true] {
        let mut probe = Probe::new(backpressure, None);
        if demand_first {
          probe.request();
        }
        let retained = probe.tell_text(shared);
        if !demand_first {
          assert_eq!(probe.observe(), (vec![], 0));
          probe.request();
        }
        let acks = usize::from(backpressure);
        assert_eq!(probe.observe(), (vec![Event::Text(String::from(TEXT))], acks));
        probe.request();
        probe.tell(7_i32);
        assert_eq!(probe.observe(), (vec![Event::Number(7)], acks));
        probe.tell(Finish);
        assert_eq!(probe.observe(), (vec![Event::Complete], 0));
        drop(retained);
      }
    }
  }
}

#[test]
fn untyped_downstream_borrows_the_shared_string_in_send_order() {
  for backpressure in [false, true] {
    for demand_first in [false, true] {
      let mut probe = Probe::new(backpressure, None);
      if demand_first {
        probe.request();
      }
      let message = Message::new(String::from(TEXT));
      let address = message.downcast_ref::<String>().expect("shared string").as_ptr() as usize;
      probe.tell(message.clone());
      if !demand_first {
        assert_eq!(probe.observe(), (vec![], 0));
        probe.request();
      }
      let acks = usize::from(backpressure);
      assert_eq!(probe.observe(), (vec![Event::BorrowedString(String::from(TEXT), address)], acks));
      probe.request();
      probe.tell(7_i32);
      assert_eq!(probe.observe(), (vec![Event::Number(7)], acks));
      probe.tell(Finish);
      assert_eq!(probe.observe(), (vec![Event::Complete], 0));
      drop(message);
    }
  }
}

#[test]
fn backpressure_rejects_a_second_send_before_demand_without_ack() {
  for shared in [false, true] {
    let mut probe = Probe::new(true, None);
    let retained = probe.tell_text(shared);
    probe.tell(7_i32);
    let error = String::from("Received new element before ack was signaled back");
    assert_eq!(probe.observe(), (vec![Event::Error(error)], 0));
    drop(retained);
  }
}

#[test]
fn integer_map_rejects_the_wrong_type_before_calling_the_mapper() {
  for backpressure in [false, true] {
    for demand_first in [false, true] {
      for shared in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut probe = Probe::new(backpressure, Some(calls.clone()));
        if demand_first {
          probe.request();
        }
        let retained = probe.tell_text(shared);
        if !demand_first {
          assert_eq!(probe.observe(), (vec![], 0));
          probe.request();
        }
        let error = String::from("stream element type mismatch on grab");
        assert_eq!(probe.observe(), (vec![Event::Error(error)], usize::from(backpressure)));
        probe.tell(7_i32);
        assert_eq!(probe.observe(), (vec![], 0));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        drop(retained);
      }
    }
  }
}

#[test]
fn source_does_not_clone_an_element_it_drops_without_demand() {
  let (mut system, supervisor) = TestSystem::start("ActorRefSourceNoDemand");
  let (source, reference) =
    ActorRefSource::<CountClones>::new(CompletionMatcher::empty(), FailureMatcher::empty(), 0, OverflowStrategy::Fail)
      .try_create_logic(0, &Attributes::none(), &supervisor)
      .expect("register source");
  let downstream = StageLogic::new(vec![0], vec![]);
  let mut interpreter =
    GraphInterpreter::new(vec![source, downstream], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
      .with_supervisor(supervisor);
  interpreter.init();
  let clones = Arc::new(AtomicUsize::new(0));
  reference.tell(CountClones(clones.clone()), reference.no_sender());
  system.run_until_idle();
  assert_eq!(interpreter.run_async_inputs(usize::MAX, EVENT_LIMIT), 1);
  assert_eq!(clones.load(Ordering::SeqCst), 0);
  assert!(!interpreter.stage(0).is_finalized());
}
