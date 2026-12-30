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

//! The contracts of the actor ports, run against the std and the tokio
//! adaptors (#951, design §7).

/// Runs each contract function of the enclosing module, under the same name,
/// once for each adaptor, in a module named after the adaptor. Each function
/// takes a closure that makes a fresh instance.
macro_rules! contract_tests {
  ($contracts:tt, $($(#[$attr:meta])* $adaptor:ident => $new:expr),+ $(,)?) => {
    $(contract_tests!(@adaptor $(#[$attr])* $adaptor, $new, $contracts);)+
  };
  (@adaptor $(#[$attr:meta])* $adaptor:ident, $new:expr, [$($contract:ident),* $(,)?]) => {
    $(#[$attr])*
    mod $adaptor {
      use super::*;

      $(
        #[test]
        fn $contract() {
          super::$contract(|| $new);
        }
      )*
    }
  };
}

mod clock;
#[cfg(feature = "tokio")]
mod drive_cancellation;
#[cfg(feature = "tokio")]
mod spawned_system;
mod tick_driver;
#[cfg(feature = "tokio")]
mod tick_shutdown_replay;
#[cfg(feature = "tokio")]
mod tokio_default_dispatcher;
#[cfg(feature = "tokio")]
mod tokio_system;
mod transport;
mod wake_signal;
