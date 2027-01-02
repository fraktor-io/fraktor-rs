// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Graphs of the stream supervision and error handling example.
//!
//! Each function takes the decider, or the number of attempts, so that the tests can also run it with a wrong one.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `docs/src/test/scala/docs/stream/FlowErrorDocSpec.scala`
//! (`#stop`, `#resume`, `#resume-section`, `#restart-section`, `#recover`, `#recoverWithRetries`).

mod division_by_zero_error;
mod negative_number_error;

use std::convert::identity;

pub use division_by_zero_error::DivisionByZeroError;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, RunnableGraph, Source},
  error::StreamError,
  operators::{
    basic_sources_sinks::SinkValue,
    recover::{RecoverSource, RecoverStage, RecoverWithStage},
    AccumulateStage, MapStage,
  },
  supervision::SupervisionDecider,
  traversal::Keep,
};
pub use negative_number_error::NegativeNumberError;

use crate::stream_support::{fold_sink, plain_flow, seq_sink};

fn hundred_divided_by(divisor: i32) -> Result<i32, DivisionByZeroError> {
  100_i32.checked_div(divisor).ok_or(DivisionByZeroError)
}

/// Resumes after a [`DivisionByZeroError`] and stops the stream on every other error.
#[must_use]
pub fn resume_on_division_by_zero() -> SupervisionDecider {
  SupervisionDecider::new(|error| match error.downcast_ref::<DivisionByZeroError>() {
    | Some(_) => SupervisionDecider::resuming().decide(error),
    | None => SupervisionDecider::stopping().decide(error),
  })
}

/// Restarts the stage after a [`NegativeNumberError`] and stops the stream on every other error.
#[must_use]
pub fn restart_on_negative_number() -> SupervisionDecider {
  SupervisionDecider::new(|error| match error.downcast_ref::<NegativeNumberError>() {
    | Some(_) => SupervisionDecider::restarting().decide(error),
    | None => SupervisionDecider::stopping().decide(error),
  })
}

/// Divides 100 by 0 to 5 and adds up the quotients, without a supervision strategy (`#stop`, lines 28-33).
#[must_use]
pub fn sum_of_quotients() -> RunnableGraph<SinkValue<i32>> {
  Source::from_vec((0..=5).collect())
    .via_stage(MapStage::try_new(hundred_divided_by))
    .to_mat(fold_sink(0, |sum, quotient| *sum += quotient), Keep::right)
}

/// Runs [`sum_of_quotients`] with `decider` for the whole graph (`#resume`, lines 41-55).
#[must_use]
pub fn supervised_sum_of_quotients(decider: SupervisionDecider) -> RunnableGraph<SinkValue<i32>> {
  sum_of_quotients().with_attributes(Attributes::supervision_strategy(decider))
}

/// Applies `decider` to one section of the stream, whose `filter` and `map` both can divide by zero
/// (`#resume-section`, lines 61-75).
///
/// The predicate of `filter` cannot return an error, so `try_map` tests the element and `collect` keeps the
/// ones that passed.
#[must_use]
pub fn sum_of_supervised_section(decider: SupervisionDecider) -> RunnableGraph<SinkValue<i32>> {
  let section = plain_flow(|flow| {
    flow
      .try_map(|number: i32| {
        let quotient = hundred_divided_by(number).map_err(StreamError::from_error)?;
        Ok((quotient < 50).then_some(number))
      })
      .collect(identity)
  })
  .via_stage(MapStage::try_new(|number: i32| hundred_divided_by(5 - number)))
  .with_attributes(Attributes::supervision_strategy(decider));
  Source::from_vec((0..=5).collect()).via(section).to_mat(fold_sink(0, |sum, quotient| *sum += quotient), Keep::right)
}

/// Emits the running total of 1, 3, -1, 5 and 7, where the negative number fails `scan`
/// (`#restart-section`, lines 81-97).
#[must_use]
pub fn running_total_with_negative_number(decider: SupervisionDecider) -> RunnableGraph<SinkValue<Vec<i32>>> {
  let totals = Flow::from_function(identity)
    .via_stage(AccumulateStage::try_scan(0, |total: &mut i32, number: i32| {
      if number < 0 {
        return Err(NegativeNumberError);
      }
      *total += number;
      Ok(())
    }))
    .with_attributes(Attributes::supervision_strategy(decider));
  Source::from_vec(vec![1, 3, -1, 5, 7])
    .via(totals)
    .via(plain_flow(|flow| flow.limit(1000)))
    .to_mat(seq_sink(), Keep::right)
}

/// Fails at the number 4 and emits what `replacement` answers for the error as the last element
/// (`#recover`, lines 103-113).
///
/// The error reaches the sink when `replacement` answers `None`.
#[must_use]
pub fn recover_from_bad_value(
  replacement: impl Fn(&StreamError) -> Option<String> + Send + Sync + 'static,
) -> RunnableGraph<SinkValue<Vec<String>>> {
  Source::from_vec((0..=6).collect())
    .via_stage(MapStage::try_new(|number: i32| match number {
      | 4 | 5 => Err(StreamError::from_message(format!("Boom! Bad value found: {number}"))),
      | _ => Ok(number.to_string()),
    }))
    .via_stage(RecoverStage::new(replacement))
    .to_mat(seq_sink(), Keep::right)
}

/// Fails at the number 5 and goes on with a second source, at most `attempts` times
/// (`#recoverWithRetries`, lines 128-140).
#[must_use]
pub fn recover_with_plan_b(attempts: i32) -> RunnableGraph<SinkValue<Vec<String>>> {
  let plan_b = RecoverSource::from_vec(["five", "six", "seven", "eight"].map(String::from).to_vec());
  Source::from_vec((0..=10).collect())
    .via_stage(MapStage::try_new(|number: i32| {
      if number < 5 {
        Ok(number.to_string())
      } else {
        Err(StreamError::from_message("Boom!"))
      }
    }))
    .via_stage(RecoverWithStage::with_retries(attempts, move |_error| Some(plan_b.clone())))
    .to_mat(seq_sink(), Keep::right)
}
