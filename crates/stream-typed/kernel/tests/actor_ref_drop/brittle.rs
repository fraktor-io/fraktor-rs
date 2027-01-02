// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Values of the user whose `Drop` panics, one for each thing that a builder takes.

use std::{
  collections::BTreeSet,
  error::Error,
  fmt, mem,
  sync::{Arc, Mutex},
};

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use serde::Deserialize;

pub(crate) const DROP_PANIC: &str = "the drop of a value of the user panics (expected)";
pub(crate) const FUNCTION_PANIC: &str = "a function of the user panics (expected)";
/// Completes a source.
pub(crate) const DONE: &str = "done";
/// Makes the function that looks at it panic.
pub(crate) const FAIL: &str = "fail";

/// A value that a builder takes, or the one that a stage handles while a function panics.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Capture {
  TargetReference,
  CompletionMatcher,
  FailureMatcher,
  AckMessage,
  MessageAdapter,
  InitFunction,
  ExpectedAck,
  CompleteMessage,
  FailureFunction,
  MakeMessage,
  Handled,
}

/// Notes its drop, and panics then if it is armed.
#[derive(Debug)]
pub(crate) struct Bomb {
  capture: Capture,
  armed: bool,
  dropped: Arc<Mutex<Vec<Capture>>>,
}

impl Bomb {
  /// Makes the closure that calls it own the bomb, which is still there while the closure runs.
  pub(crate) fn stay(&self) {
    assert!(!self.dropped.lock().expect("drops").contains(&self.capture), "{:?} went too early", self.capture);
  }
}

impl Drop for Bomb {
  fn drop(&mut self) {
    self.dropped.lock().expect("drops").push(self.capture);
    assert!(!self.armed, "{DROP_PANIC}");
  }
}

/// Hands out the bombs of one blueprint.
pub(crate) struct Bombs {
  armed: BTreeSet<Capture>,
  dropped: Arc<Mutex<Vec<Capture>>>,
}

impl Bombs {
  pub(crate) fn new(armed: BTreeSet<Capture>) -> Self {
    Self { armed, dropped: Arc::default() }
  }

  pub(crate) fn of(&self, capture: Capture) -> Bomb {
    Bomb { capture, armed: self.armed.contains(&capture), dropped: Arc::clone(&self.dropped) }
  }

  /// Takes the bombs that have gone, each of them only once.
  pub(crate) fn take_dropped(&self) -> BTreeSet<Capture> {
    let all = mem::take(&mut *self.dropped.lock().expect("drops"));
    let each: BTreeSet<Capture> = all.iter().copied().collect();
    assert_eq!(each.len(), all.len(), "a value is dropped twice: {all:?}");
    each
  }
}

/// An element, an acknowledgement and a message to a target. A clone has no bomb.
#[derive(Debug)]
pub(crate) struct Value {
  pub(crate) word: &'static str,
  pub(crate) acks: Option<ActorRef<Value>>,
  _bomb: Option<Bomb>,
}

impl Value {
  pub(crate) const fn new(word: &'static str) -> Self {
    Self { word, acks: None, _bomb: None }
  }

  pub(crate) const fn with(word: &'static str, bomb: Bomb) -> Self {
    Self { word, acks: None, _bomb: Some(bomb) }
  }

  pub(crate) const fn init(acks: ActorRef<Self>) -> Self {
    Self { word: "init", acks: Some(acks), _bomb: None }
  }
}

impl Clone for Value {
  fn clone(&self) -> Self {
    Self { word: self.word, acks: self.acks.clone(), _bomb: None }
  }
}

impl PartialEq for Value {
  fn eq(&self, other: &Self) -> bool {
    assert!(other.word != FAIL, "{FUNCTION_PANIC}");
    self.word == other.word
  }
}

/// An error of the user that a stream fails with.
#[derive(Debug)]
pub(crate) struct BrittleError(pub(crate) Bomb);

impl fmt::Display for BrittleError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.0.stay();
    formatter.write_str(FAIL)
  }
}

impl Error for BrittleError {}
