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

//! `asOutputStream` (`OutputStreamSourceStage.scala`): a source whose bytes a writer pushes chunk
//! by chunk.

mod adapter_to_stage_message;
mod output_stream_adapter;
mod output_stream_source_stage;
mod permit_pool;
mod stage_end;

use adapter_to_stage_message::AdapterToStageMessage;
pub use output_stream_adapter::OutputStreamAdapter;
pub use output_stream_source_stage::OutputStreamSourceStage;
use permit_pool::PermitPool;
use stage_end::StageEnd;
