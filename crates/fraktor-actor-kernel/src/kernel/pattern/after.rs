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

//! `after`, after `org.apache.pekko.pattern.FutureTimeoutSupport.after`.

use core::future::Future;
use core::time::Duration;

/// Waits `duration`, then starts `value` and returns its output.
///
/// Mirrors `after(duration, using)(value)` (`FutureTimeoutSupport.scala:48-62`):
/// `value` is not started before the wait ends, and a zero `duration`
/// starts it at once without waiting. As `retry_with` does, the caller
/// supplies the wait: `wait_for` returns a future that completes once the
/// duration it is given has passed on the caller's scheduler or clock.
pub async fn after<F, W>(
  duration: Duration,
  wait_for: impl FnOnce(Duration) -> W,
  value: impl FnOnce() -> F,
) -> F::Output
where
  F: Future,
  W: Future<Output = ()>,
{
  if !duration.is_zero() {
    wait_for(duration).await;
  }
  value().await
}
