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

//! The handle of a machine that has stopped.

use std::time::Duration;

use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::{fraktorspec::FraktorSpec, test_fsm_ref::TestFsmRef};

use super::{
  super::{
    stage::{Call, Values},
    support::{failure_of, machine},
    value::Value,
  },
  unknown, Owner,
};

const TIMER: &str = "timer";
const DELAY: Duration = Duration::from_secs(1);

pub(super) struct Machine {
  fsm: TestFsmRef<u32, Option<Value>>,
  spec: FraktorSpec,
}

impl Machine {
  pub(super) fn open() -> Self {
    let mut spec = FraktorSpec::new("TestKitQueueDropMbt");
    let fsm = TestFsmRef::new(spec.system_mut(), machine);
    spec.terminate();
    Self { fsm, spec }
  }
}

impl Owner for Machine {
  fn fail(&mut self, call: Call, _waiting: usize, values: &mut Values) -> bool {
    let fsm = &self.fsm;
    let value = values.next();
    let failure = match call {
      | Call::SetState => failure_of(|| fsm.set_state(None, Some(Some(value)), None)),
      | Call::StartSingleTimer => failure_of(|| fsm.start_single_timer(TIMER, Message::new(value), DELAY)),
      | Call::StartDelayTimer => failure_of(|| fsm.start_timer_with_fixed_delay(TIMER, Message::new(value), DELAY)),
      | Call::StartRateTimer => failure_of(|| fsm.start_timer_at_fixed_rate(TIMER, Message::new(value), DELAY)),
      | other => return unknown(other),
    };
    failure == "underlying actor is terminated"
  }

  fn close_before_its_system(self: Box<Self>) {
    let Self { fsm, spec } = *self;
    drop(fsm);
    drop(spec);
  }
}
