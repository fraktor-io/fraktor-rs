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

//! Stream materializer and snapshot inspection (`Materializer.scala`, `MaterializerState.scala`).

mod flow_names;
mod interpreter_snapshot;
mod logic_snapshot;
mod materializer_guardian;
mod materializer_promise;
mod materializer_settings;
mod materializer_started;
mod materializer_state;
mod retained_registry;
mod retention_handle;
mod start_materializer;
mod start_materializer_with_attributes;
mod stream_materializer;
mod stream_snapshot;
mod stream_snapshots_future;
mod sub_fusing_actor_materializer;
mod system_materializer;
mod system_materializer_error;
mod system_materializer_id;

pub(crate) use flow_names::FlowNames;
pub use interpreter_snapshot::InterpreterSnapshot;
pub use logic_snapshot::LogicSnapshot;
use materializer_guardian::MaterializerGuardian;
pub(crate) use materializer_promise::MaterializerPromise;
pub use materializer_settings::MaterializerSettings;
use materializer_started::MaterializerStarted;
pub use materializer_state::MaterializerState;
pub(crate) use retained_registry::RetainedRegistry;
pub(crate) use retention_handle::RetentionHandle;
use start_materializer::StartMaterializer;
use start_materializer_with_attributes::StartMaterializerWithAttributes;
pub use stream_materializer::StreamMaterializer;
pub use stream_snapshot::StreamSnapshot;
pub use stream_snapshots_future::StreamSnapshotsFuture;
pub(crate) use sub_fusing_actor_materializer::RegisterShellFn;
pub use sub_fusing_actor_materializer::SubFusingActorMaterializer;
pub use system_materializer::{SystemMaterializer, SYSTEM_MATERIALIZER};
pub use system_materializer_error::SystemMaterializerError;
pub use system_materializer_id::SystemMaterializerId;
