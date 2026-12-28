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

//! Actions taken by `/system` (`LocalActorRefProvider.SystemGuardian`,
//! `ActorRefProvider.scala:338-381`).

/// What `/system` does in response to one [`SystemGuardianEvent`](super::SystemGuardianEvent).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum SystemGuardianAction {
  /// Register the sender as a termination hook and watch it.
  RegisterAndWatchHook,
  /// Stop the child named by `StopChild`.
  StopChild,
  /// Forget the hook that terminated or answered without stopping `/system` yet.
  RemoveHook,
  /// Notify every registered hook with `TerminationHook` and wait for their answers.
  NotifyHooks,
  /// Stop default loggers and stop `/system` itself (`stopWhenAllTerminationHooksDone`).
  StopLoggersAndSelf,
  /// Report the message as unhandled.
  Unhandled,
  /// Do nothing.
  Ignore,
}
