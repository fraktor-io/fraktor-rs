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

//! Stage handler traits and logic container (`GraphStage.scala`, unified `Result<_, StreamError>`
//! contract).

mod async_binding;
mod async_input;
mod async_input_queue;
mod async_input_route;
pub mod callback;
mod cancellation_strategy;
mod create_context;
mod deferred_cancel;
mod emission;
mod emit_queue;
mod in_handler;
mod in_out_handler;
mod materialization_env;
mod out_handler;
mod port_slots;
mod read_n;
mod reading;
mod shared_source_message;
mod stage_context;
mod stage_logic;
mod wake_gate;

pub(crate) use async_binding::AsyncBinding;
pub(crate) use async_input::{AsyncInput, InputAction};
pub use async_input_queue::AsyncInputQueue;
pub(crate) use async_input_route::{AsyncInputHost, AsyncInputRoute};
pub use cancellation_strategy::CancellationStrategy;
pub use create_context::CreateContext;
pub(crate) use emission::Emission;
pub(crate) use emit_queue::EmitQueue;
pub use in_handler::InHandler;
pub use in_out_handler::InOutHandler;
pub(crate) use in_out_handler::{InletHandler, OutletHandler};
pub use materialization_env::MaterializationEnv;
pub use out_handler::OutHandler;
pub(crate) use port_slots::PortSlots;
pub(crate) use reading::Reading;
pub(crate) use shared_source_message::SharedSourceMessage;
pub use stage_context::StageContext;
pub(crate) use stage_logic::BoundaryAbortHook;
pub use stage_logic::StageLogic;
pub(crate) use wake_gate::WakeGate;
