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

//! A probe of a real system, and its checks.

use std::{
  any::type_name,
  env, io,
  panic::{self, AssertUnwindSafe},
  process::Command,
  time::Duration,
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, FishingOutcome};
use serde::{Deserialize, Serialize};

use crate::test_kit_queue_drop::{text_of, Notes, Value};

const IN_CHILD: &str = "FRAKTOR_OTHER_TYPE_MESSAGE";
/// The test that a child process runs.
const HOST: &str = "other_type_message::stand::a_check_ends_in_a_child_process";

/// Whether a message has the type of its holder. The names are those of the model.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
pub(super) enum Origin {
  Own,
  Other,
}

/// The calls of a probe that look at its queue.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(tag = "tag")]
pub(super) enum Check {
  ExpectMessage,
  ExpectNoMessage,
  ReceiveMessage,
  ReceiveMessages,
  FishForMessage,
  FishForMessagePf,
}

/// How a check has ended.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
pub(super) enum Outcome {
  Unchecked,
  Returned,
  NamedOwn,
  NamedOther,
  TimedOut,
}

/// A message, with its place among all messages of a walk.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(super) struct Letter {
  pub(super) id: usize,
  pub(super) origin: Origin,
}

/// A message of another type than the one of its holder. Its drop panics, too.
pub(super) struct Foreign(pub(super) Value);

/// A probe, and the letters that it was told.
pub(super) struct Stand {
  probe: TestProbe<Value>,
  kit: ActorTestKit,
  notes: Notes,
  told: Vec<Letter>,
}

impl Stand {
  pub(super) fn new(notes: Notes) -> Self {
    let kit = ActorTestKit::new("OtherTypeMessage");
    Self { probe: kit.create_test_probe(), kit, notes, told: Vec::new() }
  }

  /// Tells the probe `letter`, and returns whether the sender goes on.
  pub(super) fn tell(&mut self, letter: Letter) -> bool {
    let value = self.notes.value(letter.id);
    let target = self.probe.actor_ref();
    let sent = panic::catch_unwind(AssertUnwindSafe(|| match letter.origin {
      | Origin::Own => target.tell(value),
      | Origin::Other => target.unsafe_upcast().tell(Foreign(value)),
    }));
    self.told.push(letter);
    self.kit.system().classic().downgrade().run_until_idle();
    sent.is_ok()
  }

  /// The letters that no check has taken yet, oldest first.
  pub(super) fn waiting(&self) -> Vec<Letter> {
    let dropped = self.notes.dropped();
    self.told.iter().filter(|letter| !dropped.contains(&letter.id)).copied().collect()
  }

  /// Makes `check`, and lets every message go that it returns.
  pub(super) fn look(&self, check: Check) -> io::Result<Outcome> {
    // The expected message writes to other notes, as it is none of the probe.
    let expected = Notes::default().value(self.waiting().first().map_or(usize::MAX, |letter| letter.id));
    let (probe, now) = (&self.probe, Duration::ZERO);
    let call = || match check {
      | Check::ExpectMessage => vec![probe.expect_message_within(now, expected)],
      | Check::ExpectNoMessage => {
        expected.disarm();
        probe.expect_no_message_within(now);
        Vec::new()
      },
      | Check::ReceiveMessage => {
        expected.disarm();
        vec![probe.receive_message_within(now)]
      },
      | Check::ReceiveMessages => {
        expected.disarm();
        probe.receive_messages_within(2, now)
      },
      | Check::FishForMessage => {
        expected.disarm();
        probe.fish_for_message(now, "", |_| FishingOutcome::Continue)
      },
      | Check::FishForMessagePf => {
        expected.disarm();
        probe.fish_for_message_pf(now, "", |_| Some(FishingOutcome::Continue))
      },
    };
    let failure = match panic::catch_unwind(AssertUnwindSafe(call)) {
      | Ok(returned) => {
        drop(DropOneByOne(returned));
        return Ok(Outcome::Returned);
      },
      | Err(failure) => text_of(failure),
    };
    if failure.contains(&format!("a message of type {}", type_name::<Foreign>())) {
      Ok(Outcome::NamedOther)
    } else if failure.starts_with("Received unexpected message Value") {
      Ok(Outcome::NamedOwn)
    } else if failure.to_lowercase().starts_with("timeout (") {
      Ok(Outcome::TimedOut)
    } else {
      Err(io::Error::other(format!("{check:?} fails with `{failure}`")))
    }
  }

  /// Makes `check` on a probe with the same letters in a child process, and returns whether the process comes
  /// to its end. A panic of a message that meets the failure of the check would abort it.
  pub(super) fn ends_in_a_child_process(&self, check: Check) -> io::Result<bool> {
    let output = Command::new(env::current_exe()?)
      .args(["--exact", HOST, "--nocapture"])
      .env(IN_CHILD, serde_json::to_string(&(self.waiting(), check))?)
      // A backtrace for each panic would take most of the time.
      .env("RUST_BACKTRACE", "0")
      .output()?;
    Ok(output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"))
  }
}

/// Makes a check in a child process. Without the order of a parent there is nothing to do.
#[test]
fn a_check_ends_in_a_child_process() {
  let Some(order) = env::var_os(IN_CHILD) else {
    return;
  };
  let (letters, check): (Vec<Letter>, Check) =
    serde_json::from_str(&order.to_string_lossy()).expect("the parent names letters and a check");
  let mut stand = Stand::new(Notes::default());
  for letter in letters {
    assert!(stand.tell(letter), "the sender goes on");
  }
  stand.look(check).expect("the check returns, or fails with a message that the model knows");
}
