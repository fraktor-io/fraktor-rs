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

//! A Classic test kit: a spec with its system, and a test probe.

use std::{
  sync::{
    atomic::{AtomicBool, Ordering::Relaxed},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, logging::Warning},
  message::Message,
};
use fraktor_testkit::{
  event_filter::EventFilter,
  fraktorspec::FraktorSpec,
  test_kit::{expected_messages::ClassOf, AutoPilot, AutoPilotControl, ReceiveWhile, TestProbe},
};

use super::{
  super::{
    stage::{Call, Slot, Values},
    support::failure_of,
    value::Value,
  },
  exceed_the_limit, is_too_quick, is_too_slow, too_long, unknown, Owner, LIMIT,
};

const PICK_FAILS: &str = "the pick fails";

struct Pilot {
  value: Value,
  ends: Arc<AtomicBool>,
}

impl AutoPilot for Pilot {
  fn run(&mut self, _sender: &ActorRef, _message: Message) -> AutoPilotControl {
    self.value.look();
    if self.ends.swap(false, Relaxed) {
      AutoPilotControl::NoAutoPilot
    } else {
      AutoPilotControl::KeepRunning
    }
  }
}

pub(super) struct ClassicKit {
  probe: TestProbe,
  spec: FraktorSpec,
  /// Tells the auto-pilot that the next message is its last one.
  pilot_ends: Arc<AtomicBool>,
}

impl ClassicKit {
  pub(super) fn open() -> Self {
    let mut spec = FraktorSpec::new("TestKitQueueDropMbt");
    let probe = TestProbe::new(spec.system_mut());
    Self { probe, spec, pilot_ends: Arc::default() }
  }

  fn settle(&self) {
    self.spec.system().downgrade().run_until_idle();
  }

  fn send(&self, message: Message) {
    let target = self.probe.ref_handle();
    target.tell(message, target.no_sender());
    self.settle();
  }

  /// Sends a message that is no value behind those that wait.
  fn send_another(&self) {
    self.send(Message::new("another"));
  }

  fn fail_to_receive(&mut self, call: Call, waiting: usize) -> bool {
    let wanted = waiting + 1;
    match call {
      | Call::ReceiveTooMany => {
        failure_of(|| drop(self.probe.receive_n(wanted, Duration::ZERO)))
          == format!("timeout (0ns) while expecting {wanted} messages (got {waiting})")
      },
      | Call::PickFails => {
        self.send_another();
        let pick = |message: &Message| Some(message.downcast_ref::<Value>().expect(PICK_FAILS).clone());
        failure_of(|| drop(self.probe.receive_while(ReceiveWhile::new().max(Duration::ZERO), pick))) == PICK_FAILS
      },
      | Call::ExpectAllOf => {
        self.send_another();
        failure_of(|| drop(self.probe.expect_msg_all_of(&vec!["nothing"; wanted])))
          .starts_with("not found [\"nothing\"")
      },
      | other => unknown(other),
    }
  }

  /// Finds a message of another class beside `value`, both in the queue of the spec itself.
  fn fail_to_find_the_class(&mut self, value: Value) -> bool {
    let target = self.spec.test_actor();
    target.tell(value, target.no_sender());
    target.tell("another", target.no_sender());
    failure_of(|| drop(self.spec.expect_msg_all_class_of(&[ClassOf::of::<Value>(); 2])))
      .contains("found non-matching object(s)")
  }

  /// Counts one event where the filter allows none.
  fn fail_to_filter(&mut self, call: Call, value: Value) -> bool {
    let filter = EventFilter::warning().with_occurrences(0);
    let stream = self.spec.system().event_stream();
    let block = || {
      stream.publish(Warning::new("src".to_owned(), 0, "event"));
      value
    };
    let failure = match call {
      | Call::InterceptTooMany => failure_of(|| drop(filter.intercept(self.spec.system_mut(), block))),
      | Call::FilterEventsTooMany => failure_of(|| drop(self.spec.filter_events(&[filter], |_| block()))),
      | other => return unknown(other),
    };
    failure.contains("expected 0 event(s) matching") && failure.contains("but found 1")
  }
}

impl Owner for ClassicKit {
  fn arrive(&mut self, value: Value) {
    self.send(Message::new(value));
  }

  fn receive(&mut self, count: usize) -> Vec<Value> {
    let received = self.probe.receive_n(count, Duration::ZERO);
    let values = received.iter().map(|message| message.downcast_ref::<Value>().expect("a value"));
    // The probe still shares the last message, so the test takes a copy of each one.
    values.inspect(|value| value.disarm()).cloned().collect()
  }

  fn glance(&mut self) {
    drop(self.probe.receive_n(1, Duration::ZERO));
  }

  fn install(&mut self, slot: Slot, value: Value) {
    match slot {
      | Slot::Filter => self.probe.ignore_msg(move |_| {
        value.look();
        false
      }),
      | Slot::Pilot => self.probe.set_auto_pilot(Pilot { value, ends: Arc::clone(&self.pilot_ends) }),
      | Slot::Custom => panic!("no {slot:?} is kept here"),
    }
    self.settle();
  }

  fn end_pilot(&mut self, value: Value) {
    self.pilot_ends.store(true, Relaxed);
    self.arrive(value);
  }

  fn fail(&mut self, call: Call, waiting: usize, values: &mut Values) -> bool {
    match call {
      | Call::ExpectNothing => failure_of(|| self.probe.expect_no_message(Duration::ZERO))
        .starts_with("assertion failed: received unexpected message"),
      | Call::BlockTooQuick => is_too_quick(&failure_of(|| {
        drop(self.spec.within_range(too_long(), too_long(), |_| values.next()));
      })),
      | Call::BlockTooSlow => is_too_slow(&failure_of(|| {
        drop(self.spec.within(LIMIT, |_| {
          exceed_the_limit();
          values.next()
        }));
      })),
      | Call::InterceptTooMany | Call::FilterEventsTooMany => self.fail_to_filter(call, values.next()),
      | Call::ExpectAllClassOf => self.fail_to_find_the_class(values.next()),
      | call => self.fail_to_receive(call, waiting),
    }
  }

  fn close_before_its_system(self: Box<Self>) {
    let Self { mut spec, probe, .. } = *self;
    drop(probe);
    spec.terminate();
  }

  fn close_after_its_system(self: Box<Self>) {
    let Self { mut spec, probe, .. } = *self;
    spec.terminate();
    drop(spec);
    drop(probe);
  }
}
