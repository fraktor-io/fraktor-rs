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

//! The selector, whose thread owns the sockets of both transports.

mod command;
mod connecting;
mod registration;
mod reservation;
mod selector_core;
mod selector_loop;
mod socket_cell;
mod std_io_selector;

pub(super) use command::Command;
use connecting::Connecting;
pub(super) use registration::Registration;
pub(super) use reservation::Reservation;
pub(super) use selector_core::SelectorCore;
pub(super) use socket_cell::SocketCell;
pub(super) use std_io_selector::StdIoSelector;
