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

//! `ScriptedTest.Script` (`stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/ScriptedTest.scala:44-138`):
//! the inputs a test feeds an operator and the outputs it must produce, phase by phase.

use std::{fmt, iter::repeat_n, sync::Arc};

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, UserValue};

/// An immutable script of provided inputs and expected outputs (`ScriptedTest.Script`).
///
/// Each phase `(ins, outs)` allows `outs` to be produced once the last input of `ins` was
/// provided. Every transition returns the next script; failures panic with the upstream
/// `ScriptException` / assertion messages.
#[derive(Clone)]
pub struct Script<In, Out> {
  provided_inputs: Arc<DropOneByOne<Vec<In>>>,
  expected_outputs: Arc<DropOneByOne<Vec<Out>>>,
  jumps: Arc<[usize]>,
  input_cursor: usize,
  output_cursor: usize,
  output_end_cursor: usize,
  completed: bool,
}

impl<In: Clone + fmt::Debug, Out: Clone + PartialEq + fmt::Debug> Script<In, Out> {
  /// Builds a script from `(inputs, expected outputs)` phases (`Script.apply`, `ScriptedTest.scala:44-62`).
  ///
  /// # Panics
  ///
  /// Panics if a phase has no input (upstream `require(jumps.size == providedInputs.size)`).
  #[must_use]
  pub fn new(phases: impl IntoIterator<Item = (Vec<In>, Vec<Out>)>) -> Self {
    let mut provided_inputs = DropOneByOne(Vec::new());
    let mut expected_outputs = DropOneByOne(Vec::new());
    let mut jumps = Vec::new();
    let mut has_inputs = true;
    for (ins, outs) in phases {
      has_inputs &= !ins.is_empty();
      jumps.extend(repeat_n(0, ins.len().saturating_sub(1)));
      jumps.push(outs.len());
      provided_inputs.extend(ins);
      expected_outputs.extend(outs);
    }
    assert!(has_inputs, "every script phase needs at least one input");
    Self {
      provided_inputs: Arc::new(provided_inputs),
      expected_outputs: Arc::new(expected_outputs),
      jumps: jumps.into(),
      input_cursor: 0,
      output_cursor: 0,
      output_end_cursor: 0,
      completed: false,
    }
  }

  /// Returns the next input and the script after providing it (`Script.provideInput`).
  ///
  /// # Panics
  ///
  /// Panics if no input is pending.
  #[must_use]
  pub fn provide_input(&self) -> (In, Self) {
    assert!(self.some_ins_pending(), "Script cannot provide more input.");
    let input = self.provided_inputs[self.input_cursor].clone();
    let next = Self {
      input_cursor: self.input_cursor + 1,
      output_end_cursor: self.output_end_cursor + self.jumps[self.input_cursor],
      ..self.clone()
    };
    (input, next)
  }

  /// Checks `out` against the next expected output and returns the script after consuming it
  /// (`Script.consumeOutput`).
  ///
  /// # Panics
  ///
  /// Panics if no output may be produced right now or `out` differs from the expected output.
  #[must_use]
  pub fn consume_output(&self, out: Out) -> Self {
    let out = UserValue::new(out);
    assert!(
      self.some_outs_pending(),
      "Tried to produce element {:?} but no elements should be produced right now.",
      *out
    );
    assert_eq!(*out, self.expected_outputs[self.output_cursor], "unexpected output");
    Self { output_cursor: self.output_cursor + 1, ..self.clone() }
  }

  /// Returns the script after the operator completed (`Script.complete`).
  ///
  /// # Panics
  ///
  /// Panics if expected outputs remain (`received onComplete prematurely`).
  #[must_use]
  pub fn complete(&self) -> Self {
    assert!(self.finished(), "received onComplete prematurely");
    Self { output_cursor: self.output_cursor + 1, completed: true, ..self.clone() }
  }

  /// Returns `true` once every expected output was consumed (`Script.finished`).
  #[must_use]
  pub fn finished(&self) -> bool {
    self.output_cursor == self.expected_outputs.len()
  }

  /// Returns `true` once the operator completed (`Script.completed`).
  #[must_use]
  pub const fn completed(&self) -> bool {
    self.completed
  }

  /// Returns the number of expected outputs (`Script.expectedOutputs.size`).
  #[must_use]
  pub fn expected_output_count(&self) -> usize {
    self.expected_outputs.len()
  }

  /// Returns the signed number of released outputs still pending, or -1 after completion (`Script.pendingOuts`).
  #[must_use]
  pub const fn pending_outs(&self) -> isize {
    self.output_end_cursor.wrapping_sub(self.output_cursor).cast_signed()
  }

  /// Returns whether the signed pending count is nonzero, including after completion (`Script.someOutsPending`).
  #[must_use]
  pub const fn some_outs_pending(&self) -> bool {
    self.pending_outs() != 0
  }

  /// Returns how many inputs remain to be provided (`Script.pendingIns`).
  #[must_use]
  pub fn pending_ins(&self) -> usize {
    self.provided_inputs.len() - self.input_cursor
  }

  /// Returns `true` if some input remains to be provided (`Script.someInsPending`).
  #[must_use]
  pub fn some_ins_pending(&self) -> bool {
    self.pending_ins() > 0
  }

  /// Describes the remaining script for failure reports (`Script.debug`).
  #[must_use]
  pub fn debug(&self) -> String {
    format!(
      "Script(pending=({} in, {} out), remainingIns={:?}, remainingOuts={:?})",
      self.pending_ins(),
      self.pending_outs(),
      &self.provided_inputs[self.input_cursor..],
      self.expected_outputs.get(self.output_cursor..).unwrap_or(&[]),
    )
  }
}
