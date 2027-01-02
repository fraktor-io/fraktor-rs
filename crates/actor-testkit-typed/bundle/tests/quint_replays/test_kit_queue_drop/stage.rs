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

//! One owner of values of the user, and what the test has seen of them.

use std::{mem, process};

use serde::{Deserialize, Serialize};

use super::{
  owner::{self, Owner},
  support::failure_of,
  value::{Notes, Value},
};

const TEST_FAILS: &str = "the test fails";

/// What the test makes. The names are those of the model, as in the other enums here.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
pub(super) enum Kind {
  Probe,
  Inbox,
  Kit,
  Scheduler,
  Reply,
  Logging,
  Machine,
}

/// What the owner keeps beside the values that wait.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(tag = "tag")]
pub(super) enum Slot {
  Filter,
  Pilot,
  Custom,
}

/// A call that fails while it has values in hand.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
pub(super) enum Call {
  ExpectNothing,
  ExpectOther,
  ReceiveTooMany,
  FishInVain,
  FishIgnoresAll,
  FishRefused,
  FisherPanics,
  TellOtherType,
  BlockTooQuick,
  BlockTooSlow,
  BlockTooLate,
  AssertGivesUp,
  ReceiveOtherType,
  PickFails,
  ExpectAllOf,
  ExpectAllClassOf,
  InterceptTooMany,
  FilterEventsTooMany,
  CallbackFails,
  RepeatFails,
  RefuseLateStart,
  RefuseZeroInterval,
  ExpectTooFewEvents,
  ExpectTooManyEvents,
  SetState,
  StartSingleTimer,
  StartDelayTimer,
  StartRateTimer,
}

impl Call {
  /// How many of the `waiting` values the call takes.
  fn takes(self, waiting: usize) -> usize {
    match self {
      | Self::ExpectNothing | Self::ExpectOther | Self::CallbackFails => waiting.min(1),
      | Self::ReceiveTooMany
      | Self::FishInVain
      | Self::FishIgnoresAll
      | Self::FishRefused
      | Self::FisherPanics
      | Self::TellOtherType
      | Self::ReceiveOtherType
      | Self::PickFails
      | Self::ExpectAllOf => waiting,
      | _ => 0,
    }
  }
}

/// When the test lets the owner go.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(tag = "tag")]
pub(super) enum Manner {
  BeforeItsSystem,
  AfterItsSystem,
  AfterItsActor,
  AsTheTestFails,
}

/// What a walk asks the stage for.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(super) enum Command {
  /// Begins a walk, without an owner.
  Clear,
  /// Begins the next test, which makes this owner.
  Open(Kind),
  Arrive,
  Receive,
  Glance,
  Install(Slot),
  EndPilot,
  RunDue,
  Cancel,
  Fail(Call),
  Close(Manner),
  /// Ends the process, as a kit does that lets two panics meet.
  Abort,
}

/// Makes the values of a walk.
#[derive(Default)]
pub(super) struct Values {
  notes: Notes,
  made: usize,
}

impl Values {
  pub(super) fn next(&mut self) -> Value {
    self.made += 1;
    self.notes.value(self.made)
  }
}

#[derive(Default)]
pub(super) struct Stage {
  owner: Option<Box<dyn Owner>>,
  values: Values,
  waiting: usize,
  pub(super) handed: usize,
  pub(super) shown: usize,
}

impl Stage {
  pub(super) fn dropped(&self) -> usize {
    self.values.notes.dropped().len()
  }

  pub(super) fn perform(&mut self, command: Command) {
    match command {
      | Command::Clear => *self = Self::default(),
      | Command::Open(kind) => *self = Self { owner: Some(owner::open(kind)), ..Self::default() },
      | Command::Close(manner) => self.close(manner),
      | Command::Abort => process::abort(),
      | command => self.use_owner(command),
    }
  }

  fn use_owner(&mut self, command: Command) {
    let owner = self.owner.as_mut().expect("the walk has opened an owner, and not closed it");
    match command {
      | Command::Arrive => {
        owner.arrive(self.values.next());
        self.waiting += 1;
      },
      | Command::Receive => {
        let received = owner.receive(mem::take(&mut self.waiting));
        received.iter().for_each(Value::disarm);
        self.handed += received.len();
      },
      | Command::Glance => {
        owner.glance();
        self.waiting -= 1;
      },
      | Command::Install(slot) => owner.install(slot, self.values.next()),
      | Command::EndPilot => {
        owner.end_pilot(self.values.next());
        self.waiting += 1;
      },
      | Command::RunDue => {
        owner.run_due();
        self.waiting = 0;
      },
      | Command::Cancel => {
        owner.cancel();
        self.waiting -= 1;
      },
      | Command::Fail(call) => {
        let is_shown = owner.fail(call, self.waiting, &mut self.values);
        self.waiting -= call.takes(self.waiting);
        self.shown += usize::from(is_shown);
      },
      | Command::Clear | Command::Open(_) | Command::Close(_) | Command::Abort => {
        panic!("{command:?} is not for an owner")
      },
    }
  }

  fn close(&mut self, manner: Manner) {
    let owner = self.owner.take().expect("the walk has opened an owner, and not closed it");
    match manner {
      | Manner::BeforeItsSystem => owner.close_before_its_system(),
      | Manner::AfterItsSystem => owner.close_after_its_system(),
      | Manner::AfterItsActor => owner.close_after_its_actor(),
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
