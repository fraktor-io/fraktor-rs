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

//! The pure termination and transition judgments of an FSM actor.

mod machine_state;
mod stop_kind;
mod termination_decision;
mod transition_decision;

pub use machine_state::FsmMachineState;
pub use stop_kind::FsmStopKind;
pub use termination_decision::FsmTerminationDecision;
pub use transition_decision::FsmTransitionDecision;
