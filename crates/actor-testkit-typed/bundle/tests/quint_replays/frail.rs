// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Values of a user whose `Drop` panics, and the process of its own that a test gives them (#3915).

use std::{
  env,
  process::Command,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, PoisonError,
  },
};

/// Names the test that a child process runs.
const CASE: &str = "FRAKTOR_TYPED_BEHAVIOR_DROP_CASE";
const DROPPED: &str = "dropped";

/// Runs `case` in a process of its own, which must end by itself. Two values that panic in one go
/// would abort it. `path` is the name of the test that calls this.
pub(crate) fn in_child_process(path: &str, case: impl FnOnce()) {
  if env::var(CASE).is_ok_and(|running| running == path) {
    case();
    return;
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", path, "--nocapture"])
    .env(CASE, path)
    .output()
    .expect("the child process starts");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "`{path}` ends with {}\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "`{path}` ran no case\n{stdout}");
}

/// What happened, and whether the values of a test panic as they are dropped.
#[derive(Default)]
pub(crate) struct Journal {
  entries: Mutex<Vec<String>>,
  armed: AtomicBool,
}

impl Journal {
  pub(crate) fn note(&self, entry: impl Into<String>) {
    self.entries.lock().unwrap_or_else(PoisonError::into_inner).push(entry.into());
  }

  pub(crate) fn count(&self, entry: &str) -> usize {
    self.entries.lock().unwrap_or_else(PoisonError::into_inner).iter().filter(|noted| *noted == entry).count()
  }

  /// Every drop of a value counts and panics from here on.
  pub(crate) fn arm(&self) {
    self.armed.store(true, Ordering::SeqCst);
  }

  pub(crate) fn disarm(&self) {
    self.armed.store(false, Ordering::SeqCst);
  }

  /// Returns how many values were dropped while they were armed.
  pub(crate) fn dropped(&self) -> usize {
    self.count(DROPPED)
  }
}

/// A value of the user. Its drop panics once the journal is armed, whoever drops it. So does the
/// drop of each clone.
#[derive(Clone)]
pub(crate) struct Frail(Arc<Journal>);

impl Frail {
  /// The text of the panic.
  pub(crate) const PANIC: &'static str = "the drop of a value panics (expected)";

  pub(crate) fn new(journal: &Arc<Journal>) -> Self {
    Self(Arc::clone(journal))
  }

  /// Makes a closure own the value.
  pub(crate) fn touch(&self) {
    assert!(!self.text().is_empty(), "a value has a text");
  }

  /// Some text, for a function that has to return one.
  pub(crate) fn text(&self) -> String {
    format!("one of {} owners", Arc::strong_count(&self.0))
  }
}

impl Drop for Frail {
  fn drop(&mut self) {
    if self.0.armed.load(Ordering::SeqCst) {
      self.0.note(DROPPED);
      panic!("{}", Self::PANIC);
    }
  }
}
