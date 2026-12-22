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

//! `asInputStream` (`InputStreamSinkStage.scala`): a sink whose bytes a reader takes chunk by chunk.

mod adapter_to_stage_message;
mod input_stream_adapter;
mod input_stream_sink_stage;
mod shared_buffer;
mod stage_end;
mod stream_to_adapter_message;

use adapter_to_stage_message::AdapterToStageMessage;
pub use input_stream_adapter::InputStreamAdapter;
pub use input_stream_sink_stage::InputStreamSinkStage;
use shared_buffer::SharedBuffer;
use stage_end::StageEnd;
use stream_to_adapter_message::StreamToAdapterMessage;
