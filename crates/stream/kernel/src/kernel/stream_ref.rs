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

//! StreamRef pairing (`impl/streamref`): the single-use materialization
//! claim, the resolver's path round trip, the termination exchange of a
//! `SourceRef` stage and its `SinkRef` partner, the `SinkRef` stage's
//! demand and sequenced sends, and the `SourceRef` stage's sequence
//! validation, receive buffer and watermark demand.

#[cfg(test)]
mod pairing_test;

mod downstream_finish;
mod materialization_claim;
mod sink_ref_stage;
mod sink_ref_state;
mod source_ref_stage;
mod source_ref_state;
mod stream_ref_command;
mod stream_ref_message;
mod stream_ref_resolver;
mod stream_ref_timer;
mod upstream_finish;

pub use downstream_finish::DownstreamFinish;
pub use materialization_claim::MaterializationClaim;
pub use sink_ref_stage::SinkRefStage;
pub use sink_ref_state::SinkRefState;
pub use source_ref_stage::SourceRefStage;
pub use source_ref_state::SourceRefState;
pub use stream_ref_command::StreamRefCommand;
pub use stream_ref_message::StreamRefMessage;
pub use stream_ref_resolver::StreamRefResolver;
pub use stream_ref_timer::StreamRefTimer;
pub use upstream_finish::UpstreamFinish;
