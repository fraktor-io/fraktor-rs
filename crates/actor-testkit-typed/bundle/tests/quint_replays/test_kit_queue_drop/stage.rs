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

//! The four owners of values of the user, each driven through its own calls.

use std::{
  mem,
  sync::{
    atomic::{AtomicBool, Ordering::Relaxed},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_testkit::{
  fraktorspec::FraktorSpec, manual_scheduler::ManualScheduler, test_kit::TestProbe as ClassicTestProbe,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, behavior_test_kit::BehaviorTestKit, test_probe::TestProbe};
use serde::Deserialize;

use super::{
  support::{failure_of, kit_with_an_adapter},
  value::{Notes, Value},
};

const TEST_FAILS: &str = "the test fails";
const CALLBACK_FAILS: &str = "the callback fails";
const DUE: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag")]
pub(super) enum Kind {
  Probe,
  Inbox,
  Kit,
  Scheduler,
}

/// How many values a failing call has taken.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
pub(super) enum Taken {
  TakesOne,
  TakesAll,
}

/// When the test lets the owner go.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
pub(super) enum Manner {
  BeforeItsSystem,
  AfterItsSystem,
  AsTheTestFails,
}

enum Owner {
  Probe(ActorTestKit, TestProbe<Value>),
  Inbox(BehaviorTestKit<Value>, ActorRef<u32>),
  Kit(FraktorSpec, ClassicTestProbe),
  /// The flag tells the next callback to fail.
  Scheduler(ManualScheduler, Arc<AtomicBool>),
}

impl Owner {
  fn open(kind: Kind, notes: &Notes) -> Self {
    match kind {
      | Kind::Probe => {
        let kit = ActorTestKit::new("TestKitQueueDropMbt");
        let probe = kit.create_test_probe();
        Self::Probe(kit, probe)
      },
      | Kind::Inbox => {
        let (kit, adapter) = kit_with_an_adapter(notes);
        Self::Inbox(kit, adapter)
      },
      | Kind::Kit => {
        let mut spec = FraktorSpec::new("TestKitQueueDropMbt");
        let probe = ClassicTestProbe::new(spec.system_mut());
        Self::Kit(spec, probe)
      },
      | Kind::Scheduler => Self::Scheduler(ManualScheduler::new(), Arc::default()),
    }
  }

  fn put(&self, value: Value) {
    match self {
      | Self::Probe(kit, probe) => {
        probe.actor_ref().tell(value);
        kit.system().classic().downgrade().run_until_idle();
      },
      | Self::Inbox(kit, _) => kit.self_inbox().actor_ref().tell(value),
      | Self::Kit(spec, probe) => {
        let target = probe.ref_handle();
        target.tell(value, target.no_sender());
        spec.system().downgrade().run_until_idle();
      },
      | Self::Scheduler(scheduler, fails) => {
        let fails = Arc::clone(fails);
        let callback = move || {
          assert!(!fails.swap(false, Relaxed), "{CALLBACK_FAILS}");
          value.look();
        };
        drop(scheduler.schedule_once(DUE, Arc::new(callback)));
      },
    }
  }

  /// Receives `count` values, which belong to the test from now on.
  fn receive(&mut self, count: usize) -> usize {
    match self {
      | Self::Probe(_, probe) => disarmed(&probe.receive_messages_within(count, Duration::ZERO)),
      | Self::Inbox(kit, _) => disarmed(&kit.self_inbox().receive_all()),
      | Self::Kit(_, probe) => {
        let received = probe.receive_n(count, Duration::ZERO);
        received.iter().for_each(|message| message.downcast_ref::<Value>().expect("a value").disarm());
        received.len()
      },
      | Self::Scheduler(..) => panic!("the model receives nothing from a scheduler"),
    }
  }

  /// Fails with one value in hand, and tells whether the test shows the message of the call.
  fn fail_with_one(&mut self, notes: &Notes) -> bool {
    match self {
      | Self::Probe(_, probe) => {
        failure_of(|| probe.expect_no_message_within(Duration::ZERO)).starts_with("Received unexpected message Value")
      },
      | Self::Inbox(kit, _) => {
        let expected = notes.value(usize::MAX);
        expected.disarm();
        failure_of(|| {
          kit.self_inbox().expect_message(expected);
        })
        .starts_with("expected: Value")
      },
      | Self::Kit(_, probe) => failure_of(|| probe.expect_no_message(Duration::ZERO))
        .starts_with("assertion failed: received unexpected message"),
      | Self::Scheduler(scheduler, fails) => {
        fails.store(true, Relaxed);
        failure_of(|| scheduler.time_passes(DUE)) == CALLBACK_FAILS
      },
    }
  }

  /// Fails with all `count` values in hand, and tells whether the test shows the message of the call.
  fn fail_with_all(&mut self, count: usize) -> bool {
    let wanted = count + 1;
    let too_few = format!("timeout (0ns) while expecting {wanted} messages (got {count})");
    match self {
      | Self::Probe(_, probe) => failure_of(|| drop(probe.receive_messages_within(wanted, Duration::ZERO))) == too_few,
      | Self::Inbox(kit, adapter) => {
        adapter.tell(7);
        failure_of(|| drop(kit.self_inbox().receive_all())).contains("holds a message for a registered message adapter")
      },
      | Self::Kit(_, probe) => failure_of(|| drop(probe.receive_n(wanted, Duration::ZERO))) == too_few,
      | Self::Scheduler(..) => panic!("the model runs one callback at a time"),
    }
  }

  fn close_before_its_system(self) {
    match self {
      | Self::Probe(mut kit, probe) => {
        drop(probe);
        kit.shutdown_test_kit();
      },
      | Self::Inbox(kit, _) => drop(kit),
      | Self::Kit(mut spec, probe) => {
        drop(probe);
        spec.terminate();
      },
      | Self::Scheduler(scheduler, _) => drop(scheduler),
    }
  }

  fn close_after_its_system(self) {
    match self {
      | Self::Probe(mut kit, probe) => {
        kit.shutdown_test_kit();
        drop(kit);
        drop(probe);
      },
      | Self::Kit(mut spec, probe) => {
        spec.terminate();
        drop(spec);
        drop(probe);
      },
      | Self::Inbox(..) | Self::Scheduler(..) => panic!("the model gives this owner no system"),
    }
  }
}

fn disarmed(values: &[Value]) -> usize {
  values.iter().for_each(Value::disarm);
  values.len()
}

/// One owner, its values and what the test has seen of them.
pub(super) struct Stage {
  owner: Option<Owner>,
  notes: Notes,
  put: usize,
  waiting: usize,
  pub(super) handed: usize,
  pub(super) shown: usize,
}

impl Stage {
  pub(super) fn open(kind: Kind) -> Self {
    let notes = Notes::default();
    Self { owner: Some(Owner::open(kind, &notes)), notes, put: 0, waiting: 0, handed: 0, shown: 0 }
  }

  fn owner(&mut self) -> &mut Owner {
    self.owner.as_mut().expect("the model has not closed the owner")
  }

  pub(super) fn dropped(&self) -> usize {
    self.notes.dropped().len()
  }

  pub(super) fn put(&mut self) {
    let value = self.notes.value(self.put);
    self.owner().put(value);
    self.put += 1;
    self.waiting += 1;
  }

  pub(super) fn receive(&mut self) {
    let count = mem::take(&mut self.waiting);
    self.handed += self.owner().receive(count);
  }

  /// Lets every callback come due.
  pub(super) fn run_due(&mut self) {
    self.waiting = 0;
    match self.owner() {
      | Owner::Scheduler(scheduler, _) => scheduler.time_passes(DUE),
      | _ => panic!("the model runs the callbacks of a scheduler"),
    }
  }

  pub(super) fn fail(&mut self, taken: Taken) {
    let is_shown = match taken {
      | Taken::TakesOne => {
        self.waiting -= 1;
        let notes = self.notes.clone();
        self.owner().fail_with_one(&notes)
      },
      | Taken::TakesAll => {
        let count = mem::take(&mut self.waiting);
        self.owner().fail_with_all(count)
      },
    };
    self.shown += usize::from(is_shown);
  }

  pub(super) fn close(&mut self, manner: Manner) {
    let owner = self.owner.take().expect("the model has not closed the owner");
    match manner {
      | Manner::BeforeItsSystem => owner.close_before_its_system(),
      | Manner::AfterItsSystem => owner.close_after_its_system(),
      | Manner::AsTheTestFails => {
        let failure = failure_of(move || {
          let _owner = owner;
          panic!("{TEST_FAILS}");
        });
        self.shown += usize::from(failure == TEST_FAILS);
      },
    }
  }
}

impl Drop for Stage {
  /// A walk may end with a full inbox, whose own queue is not part of the model (#3948).
  fn drop(&mut self) {
    if let Some(Owner::Inbox(kit, _)) = &self.owner {
      disarmed(&kit.self_inbox().receive_all());
    }
  }
}
