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

//! Basic sources and sinks (`GraphStages.scala`, `MaybeSource.scala`, `Sinks.scala`).

mod head_option_sink;
mod head_sink;
mod maybe_promise;
mod maybe_source;
mod never_sink;
mod never_source;
mod seq_stage;
mod sink_value;
mod take_last_sink;
mod tick_source;

pub use head_option_sink::HeadOptionSink;
pub use head_sink::HeadSink;
pub use maybe_promise::MaybePromise;
pub use maybe_source::MaybeSource;
pub use never_sink::NeverSink;
pub use never_source::NeverSource;
pub(crate) use seq_stage::SeqStage;
pub use sink_value::SinkValue;
pub use take_last_sink::TakeLastSink;
pub(crate) use tick_source::TickSource;
