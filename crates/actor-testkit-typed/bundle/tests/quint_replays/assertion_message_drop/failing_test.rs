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
//! A call that returns leaves a test that passes.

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
/// How a test binary ends when its tests have passed.
pub(super) const TEST_PASSED: i32 = 0;

/// The test that the child shall run.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(super) struct Case {
  pub(super) call: Call,
  pub(super) waiting: usize,
}

/// What the child has seen so far.
#[derive(Debug, Deserialize, Serialize)]
enum Note {
  /// The call is over, by its failure if there is one, after so many values were dropped. Its owner is still
  /// there.
  Ended { failure: Option<String>, dropped: usize },
  /// The test is over, after so many values were dropped.
  Left { dropped: usize },
}

/// How a child process has ended.
#[derive(Debug)]
pub(super) struct Report {
  /// The message of the failure that has left the call, if one did.
  pub(super) failure: Option<String>,
  /// The values that were dropped when the call was over, if it came to its end.
  pub(super) dropped_by_the_call: Option<usize>,
  /// The values that were dropped when the test was over, if it came to its end.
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

  /// Whether the test binary has ended as one does whose test has failed, or has passed, as the call did.
  pub(super) fn ended_as_its_call(&self) -> bool {
    self.status.code() == Some(if self.failure.is_some() { TEST_FAILED } else { TEST_PASSED })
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
        | Note::Ended { failure, dropped } => {
          report.failure = failure;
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

/// Makes a call in a child process. Without the order of a parent there is nothing to do.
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
    let failure = panic::catch_unwind(AssertUnwindSafe(call)).err().map(text_of);
    tell_the_parent(&Note::Ended { failure: failure.clone(), dropped: notes.dropped().len() });
    if let Some(failure) = failure {
      panic::resume_unwind(Box::new(failure));
    }
  };
  let outcome = panic::catch_unwind(AssertUnwindSafe(test));
  tell_the_parent(&Note::Left { dropped: notes.dropped().len() });
  if let Err(failure) = outcome {
    panic::resume_unwind(failure);
  }
}
