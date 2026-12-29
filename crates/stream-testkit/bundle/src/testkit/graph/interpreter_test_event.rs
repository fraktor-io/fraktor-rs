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

/// Event observed on a boundary probe or stage hook inside `GraphInterpreterSpecKit`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InterpreterTestEvent {
  /// Downstream requested one element from upstream probe `label`.
  RequestOne(String),
  /// Downstream probe `label` received element formatted as `value`.
  OnNext(String, String),
  /// Downstream probe `label` received normal completion.
  OnComplete(String),
  /// Downstream probe `label` received failure with message.
  OnError(String, String),
  /// Upstream probe `label` received cancellation with optional cause message.
  Cancel(String, Option<String>),
  /// Stage `label` executed `preStart`.
  PreStart(String),
  /// Stage `label` executed `postStop`.
  PostStop(String),
}
