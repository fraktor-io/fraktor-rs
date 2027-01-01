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

//! Observable events recorded by [`GraphInterpreterSpecKit`](super::GraphInterpreterSpecKit).

use fraktor_stream_kernel::kernel::error::StreamError;

/// Event observed on a boundary probe or stage hook inside `GraphInterpreterSpecKit`.
///
/// Two events with an error are equal only when they hold the [same instance](StreamError::same_instance), as two
/// `Throwable`s are. An error of another type with the same text is another error.
#[derive(Debug, Clone)]
pub enum InterpreterTestEvent {
  /// Downstream requested one element from upstream probe `label`.
  RequestOne(String),
  /// Downstream probe `label` received element formatted as `value`.
  OnNext(String, String),
  /// Downstream probe `label` received normal completion.
  OnComplete(String),
  /// Downstream probe `label` received this failure.
  OnError(String, StreamError),
  /// Upstream probe `label` received cancellation with this cause, or without one.
  Cancel(String, Option<StreamError>),
  /// Stage `label` executed `preStart`.
  PreStart(String),
  /// Stage `label` executed `postStop`.
  PostStop(String),
}

impl PartialEq for InterpreterTestEvent {
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::RequestOne(label), Self::RequestOne(other))
      | (Self::OnComplete(label), Self::OnComplete(other))
      | (Self::PreStart(label), Self::PreStart(other))
      | (Self::PostStop(label), Self::PostStop(other))
      | (Self::Cancel(label, None), Self::Cancel(other, None)) => label == other,
      | (Self::OnNext(label, value), Self::OnNext(other, other_value)) => label == other && value == other_value,
      | (Self::OnError(label, error), Self::OnError(other, other_error))
      | (Self::Cancel(label, Some(error)), Self::Cancel(other, Some(other_error))) => {
        label == other && error.same_instance(other_error)
      },
      | _ => false,
    }
  }
}

impl Eq for InterpreterTestEvent {}
