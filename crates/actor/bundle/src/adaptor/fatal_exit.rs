// SPDX-License-Identifier: Apache-2.0

//! How the platforms of the standard library end the process.

use std::io::{self, Write};
use std::process;

/// Exits the process after a fatal failure of the actor system, as the
/// platform does with a fatal error.
pub(super) fn exit_after_fatal_error() -> ! {
  let mut stderr = io::stderr().lock();
  drop(writeln!(stderr, "fraktor: exiting the process after a fatal actor system failure"));
  drop(stderr.flush());
  process::exit(-1)
}
