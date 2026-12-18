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

//! Signals observed by the downstream end of an [`AsyncTimeProbe`](super::AsyncTimeProbe).

use fraktor_stream_kernel::kernel::error::StreamError;

/// A signal the downstream probe received (`TestSubscriber` events).
#[derive(Debug)]
pub enum AsyncTimeSignal<T> {
  /// An element (`OnNext`).
  Next(T),
  /// Normal completion (`OnComplete`).
  Complete,
  /// Failure (`OnError`).
  Error(StreamError),
}
