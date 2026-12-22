// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Windows `atexit` and `SetConsoleCtrlHandler` wiring for process shutdown
//! hooks.

use core::{ffi::c_int, panic::AssertUnwindSafe};
use std::{io, panic};

use windows_sys::Win32::System::Console::{
  SetConsoleCtrlHandler, CTRL_BREAK_EVENT, CTRL_CLOSE_EVENT, CTRL_C_EVENT, CTRL_LOGOFF_EVENT, CTRL_SHUTDOWN_EVENT,
};

use super::{setup_stage::SetupStage, std_shutdown_hooks::run_process_shutdown_hooks};

extern "C" {
  fn atexit(callback: extern "C" fn()) -> c_int;
}

static ATEXIT_STAGE: SetupStage = SetupStage::new();
static CTRL_HANDLER_STAGE: SetupStage = SetupStage::new();

/// Registers the `atexit` and console control handlers that are not
/// registered yet. `ShutdownHooks::add_hook` has no error for a failed OS
/// registration, so a failure only leaves its stage pending for the next
/// `add_hook` to retry.
/// A concurrent caller gets `WouldBlock` from the stage and proceeds without waiting.
/// If the first attempt fails, the later hook lacks that handler until the next `add_hook` retries it.
pub(super) fn install() {
  drop(ATEXIT_STAGE.ensure_registered(register_atexit));
  drop(CTRL_HANDLER_STAGE.ensure_registered(register_ctrl_handler));
}

fn register_atexit() -> io::Result<()> {
  // SAFETY: `atexit_handler` is an `extern "C"` function that never unwinds.
  if unsafe { atexit(atexit_handler) } == 0 {
    Ok(())
  } else {
    Err(io::Error::other("atexit rejected the shutdown hook handler"))
  }
}

fn register_ctrl_handler() -> io::Result<()> {
  // SAFETY: `ctrl_handler` is a valid `extern "system"` console control handler that never
  // unwinds.
  if unsafe { SetConsoleCtrlHandler(Some(ctrl_handler), 1) } != 0 {
    Ok(())
  } else {
    Err(io::Error::last_os_error())
  }
}

extern "system" fn ctrl_handler(ctrl_type: u32) -> i32 {
  match ctrl_type {
    | CTRL_C_EVENT | CTRL_BREAK_EVENT | CTRL_CLOSE_EVENT | CTRL_LOGOFF_EVENT | CTRL_SHUTDOWN_EVENT => {
      drop(panic::catch_unwind(AssertUnwindSafe(run_process_shutdown_hooks)));
      0
    },
    | _ => 0,
  }
}

extern "C" fn atexit_handler() {
  drop(panic::catch_unwind(AssertUnwindSafe(run_process_shutdown_hooks)));
}
