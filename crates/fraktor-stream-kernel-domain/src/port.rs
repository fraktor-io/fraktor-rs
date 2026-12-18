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

//! Pure port protocol state machine mirroring Pekko `GraphInterpreter` (#1884).

mod chase_state;
mod chase_transition;
mod event;
mod phase;
mod protocol_error;
mod state;
mod transition;

pub use chase_state::PortChaseState;
pub use chase_transition::PortChaseTransition;
pub use event::PortEvent;
pub use phase::PortPhase;
pub use protocol_error::PortProtocolError;
pub use state::PortState;
pub use transition::PortTransition;
