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

//! Reusable sinks of `Sink.scala` (`Sink.ignore`, `Sink.foreach`, `Sink.onComplete`): the sinks, the completion
//! handle they materialize, and the one-shot callback their handler and `postStop` share.

mod completion_callback;
mod count_sink;
pub(crate) mod fanout_publisher;
mod foreach_sink;
mod ignore_stage;
mod on_complete_sink;
mod sink_completion;

pub use count_sink::CountSink;
pub use foreach_sink::ForeachSink;
pub(crate) use ignore_stage::IgnoreStage;
pub use on_complete_sink::OnCompleteSink;
pub use sink_completion::SinkCompletion;
