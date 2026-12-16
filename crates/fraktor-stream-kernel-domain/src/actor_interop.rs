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

//! Pure decisions of the actor interop operators: the stage actor's lazy dispatch, `Source.actorRef`
//! and its backpressured variant, and `Sink.actorRef` and its backpressured variant (#1898).

mod ack_gate;
mod ack_gate_admission;
mod ack_push;
mod actor_ref_element_decision;
mod actor_ref_message_class;
mod ask_reply_outcome;
mod backpressure_sink_buffer;
mod completion_strategy_kind;
mod draining_completion;
mod log_event_kind;
mod log_level_kind;
mod log_levels_policy;
mod numeric_ack;
mod sink_ack_step;
mod sink_push_step;
mod stage_actor_dispatch;
mod tell_outcome;
mod terminal_signal;
mod terminated_routing;
mod watched_stage_kind;

#[cfg(test)]
#[path = "actor_interop_test.rs"]
mod tests;

pub use ack_gate::AckGate;
pub use ack_gate_admission::AckGateAdmission;
pub use ack_push::AckPush;
pub use actor_ref_element_decision::ActorRefElementDecision;
pub use actor_ref_message_class::ActorRefMessageClass;
pub use ask_reply_outcome::AskReplyOutcome;
pub use backpressure_sink_buffer::BackpressureSinkBuffer;
pub use completion_strategy_kind::CompletionStrategyKind;
pub use draining_completion::DrainingCompletion;
pub use log_event_kind::LogEventKind;
pub use log_level_kind::LogLevelKind;
pub use log_levels_policy::LogLevelsPolicy;
pub use numeric_ack::NumericAck;
pub use sink_ack_step::SinkAckStep;
pub use sink_push_step::SinkPushStep;
pub use stage_actor_dispatch::StageActorDispatch;
pub use tell_outcome::TellOutcome;
pub use terminal_signal::TerminalSignal;
pub use terminated_routing::TerminatedRouting;
pub use watched_stage_kind::WatchedStageKind;
