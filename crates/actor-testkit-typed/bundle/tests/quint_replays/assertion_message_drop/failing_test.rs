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

//! A test that fails in a call, in a child process of this binary.
//!
//! The failure leaves the test, as it does in the tests of a user. So the test binary fails with the
//! message of the call and ends with the exit code of a failed test, unless a second panic aborts it.

use std::{
  env,
  io::{self, Write},
  panic::{self, AssertUnwindSafe},
  process::{Command, ExitStatus},
};

use serde::{Deserialize, Serialize};

use super::scene::{Call, Scene};
use crate::test_kit_queue_drop::{text_of, Notes};

const IN_CHILD: &str = "FRAKTOR_ASSERTION_MESSAGE_DROP";
/// The test that a child process runs.
const HOST: &str = "assertion_message_drop::failing_test::a_call_fails_in_a_child_process";
/// Begins the lines of the child for its parent. The kits print, too.
const NOTE: &str = "FAILING TEST ";
/// How a test binary ends when one of its tests has failed.
pub(super) const TEST_FAILED: i32 = 101;

/// The test that the child shall run.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(super) struct Case {
  pub(super) call: Call,
  pub(super) waiting: usize,
}

/// What the child has seen so far.
#[derive(Debug, Deserialize, Serialize)]
enum Note {
  /// The failure has left the call, after so many values were dropped. Its owner is still there.
  Failed { failure: String, dropped: usize },
  /// The failure has left the test, after so many values were dropped.
  Left { dropped: usize },
}

/// How a child process has ended.
#[derive(Debug)]
pub(super) struct Report {
  /// The message of the failure that has left the call, if one did.
  pub(super) failure: Option<String>,
  /// The values that were dropped when the failure had left the call, if it did.
  pub(super) dropped_by_the_call: Option<usize>,
  /// The values that were dropped when the failure had left the test, if it did.
  pub(super) dropped_by_the_test: Option<usize>,
  pub(super) status: ExitStatus,
  /// What the test binary has printed for the user.
  pub(super) errors: String,
}

impl Report {
  /// Whether the failure that has left the call begins with `message`.
  pub(super) fn shows(&self, message: &str) -> bool {
    self.failure.as_ref().is_some_and(|failure| failure.starts_with(message))
  }
}

impl Case {
  /// Runs the test in a child process, and waits for its end.
  pub(super) fn run(self) -> io::Result<Report> {
    let output = Command::new(env::current_exe()?)
      .args(["--exact", HOST, "--nocapture"])
      .env(IN_CHILD, serde_json::to_string(&self)?)
      // A backtrace for each panic would take most of the time.
      .env("RUST_BACKTRACE", "0")
      .output()?;
    let mut report = Report {
      failure: None,
      dropped_by_the_call: None,
      dropped_by_the_test: None,
      status: output.status,
      errors: String::from_utf8_lossy(&output.stderr).into_owned(),
    };
    for note in String::from_utf8_lossy(&output.stdout).lines().filter_map(|line| line.strip_prefix(NOTE)) {
      match serde_json::from_str(note)? {
        | Note::Failed { failure, dropped } => {
          report.failure = Some(failure);
          report.dropped_by_the_call = Some(dropped);
        },
        | Note::Left { dropped } => report.dropped_by_the_test = Some(dropped),
      }
    }
    Ok(report)
  }
}

fn tell_the_parent(note: &Note) {
  let note = serde_json::to_string(note).expect("a note is plain data");
  writeln!(io::stdout().lock(), "\n{NOTE}{note}").expect("the parent reads the notes");
}

/// Fails in a child process. Without the order of a parent there is nothing to do.
#[test]
fn a_call_fails_in_a_child_process() {
  let Some(case) = env::var_os(IN_CHILD) else {
    return;
  };
  let Case { call, waiting } = serde_json::from_str(&case.to_string_lossy()).expect("the parent names a case");
  let notes = Notes::default();
  let test = || {
    let Scene { owner: _owner, call } = call.prepare(&notes, waiting);
    assert!(notes.dropped().is_empty(), "the preparation drops no value");
    let failure = panic::catch_unwind(AssertUnwindSafe(call)).expect_err("the call fails");
    let failure = text_of(failure);
    tell_the_parent(&Note::Failed { failure: failure.clone(), dropped: notes.dropped().len() });
    panic::resume_unwind(Box::new(failure));
  };
  let failure = panic::catch_unwind(AssertUnwindSafe(test)).expect_err("the test fails");
  tell_the_parent(&Note::Left { dropped: notes.dropped().len() });
  panic::resume_unwind(failure);
}
