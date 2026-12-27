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

//! Internal timer execution machinery for typed actors.
//!
//! Mirrors the timer runtime portion of Pekko's
//! `org.apache.pekko.actor.typed.internal.TimerSchedulerImpl`.

pub(crate) mod actor;
mod erased_timer_adapter;
mod erased_timer_payload;
mod generation;
mod intercept_decision;
mod key_inner;
mod msg;
mod timer_scheduler_impl;

pub(crate) use erased_timer_adapter::ErasedTimerAdapter;
pub(crate) use erased_timer_payload::ErasedTimerPayload;
pub(crate) use generation::TimerGeneration;
pub(crate) use intercept_decision::TimerInterceptDecision;
pub(crate) use key_inner::TimerKeyInner;
pub(crate) use msg::TimerMsg;
pub use timer_scheduler_impl::TimerSchedulerImpl;
