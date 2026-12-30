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

//! The classic actor that runs a typed behavior, its context, and the state
//! it keeps across messages.
//!
//! Mirrors `ActorAdapter` and `ActorContextAdapter` of
//! `org.apache.pekko.actor.typed.internal.adapter`.

mod adapter;
mod adapter_cold_state;
mod adapter_state;
mod composed_stopping_behavior;
mod composed_stopping_error;
mod context_adapter;
mod type_mismatch_message;

pub(crate) use adapter::ActorAdapter;
pub(crate) use adapter_cold_state::ActorAdapterColdState;
pub(crate) use adapter_state::ActorAdapterState;
pub(crate) use composed_stopping_behavior::ComposedStoppingBehavior;
pub(crate) use context_adapter::ActorContextAdapter;
pub(crate) use type_mismatch_message::TypeMismatchMessage;
