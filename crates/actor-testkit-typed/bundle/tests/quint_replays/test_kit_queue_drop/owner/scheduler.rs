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

//! A manual scheduler, whose callbacks own the values.

use std::{
  collections::VecDeque,
  sync::{
    atomic::{AtomicBool, Ordering::Relaxed},
    Arc,
  },
  time::Duration,
};

use fraktor_testkit::manual_scheduler::{ManualScheduler, ManualSchedulerTask};

use super::{
  super::{
    stage::{Call, Values},
    support::failure_of,
    value::Value,
  },
  unknown, Owner,
};

const CALLBACK_FAILS: &str = "the callback fails";
const DUE: Duration = Duration::from_secs(1);

pub(super) struct Scheduler {
  scheduler: ManualScheduler,
  /// The callbacks that wait, oldest first.
  tasks: VecDeque<ManualSchedulerTask>,
  /// Tells the next callback to fail.
  fails: Arc<AtomicBool>,
}

impl Scheduler {
  /// The clock has moved already, so the latest delay leads out of the time range.
  pub(super) fn open() -> Self {
    let scheduler = ManualScheduler::new();
    scheduler.time_passes(DUE);
    Self { scheduler, tasks: VecDeque::new(), fails: Arc::default() }
  }

  fn failure_of_schedule(&self, delay: Duration, interval: Duration, value: Value) -> String {
    failure_of(|| drop(self.scheduler.schedule(delay, interval, Arc::new(move || panic!("{} fails", value.name())))))
  }
}

impl Owner for Scheduler {
  fn arrive(&mut self, value: Value) {
    let fails = Arc::clone(&self.fails);
    let callback = move || {
      assert!(!fails.swap(false, Relaxed), "{CALLBACK_FAILS}");
      value.look();
    };
    self.tasks.push_back(self.scheduler.schedule_once(DUE, Arc::new(callback)));
  }

  fn run_due(&mut self) {
    self.tasks.clear();
    self.scheduler.time_passes(DUE);
  }

  fn cancel(&mut self) {
    let task = self.tasks.pop_back().expect("the model cancels a callback that waits");
    assert!(task.cancel(), "the callback was waiting");
  }

  fn fail(&mut self, call: Call, _waiting: usize, values: &mut Values) -> bool {
    match call {
      | Call::CallbackFails => {
        self.tasks.pop_front();
        self.fails.store(true, Relaxed);
        failure_of(|| self.scheduler.time_passes(DUE)) == CALLBACK_FAILS
      },
      | Call::RepeatFails => {
        let value = values.next();
        let expected = format!("{} fails", value.name());
        self.failure_of_schedule(Duration::ZERO, DUE, value) == expected
      },
      | Call::RefuseLateStart => {
        self.failure_of_schedule(Duration::MAX, DUE, values.next())
          == "the first deadline of a registration must fit the time range"
      },
      | Call::RefuseZeroInterval => {
        self.failure_of_schedule(Duration::ZERO, Duration::ZERO, values.next())
          == "a repeating schedule needs a non-zero interval"
      },
      | other => unknown(other),
    }
  }

  fn close_before_its_system(self: Box<Self>) {
    drop(self);
  }
}
