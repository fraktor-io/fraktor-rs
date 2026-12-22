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

//! Island actor interpreter, subfused shell management, and Detacher stage (#1888).

mod actor_graph_interpreter;
mod actor_graph_interpreter_command;
mod detacher_logic;
mod graph_interpreter_shell;

pub use actor_graph_interpreter::ActorGraphInterpreter;
pub(crate) use actor_graph_interpreter_command::ActorGraphInterpreterCommand;
pub use detacher_logic::DetacherLogic;
pub use graph_interpreter_shell::GraphInterpreterShell;
