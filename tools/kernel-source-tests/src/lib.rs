//! The kernel's source, built as a library of its own (#1021, #964, #931 S10).
//!
//! The root holds only what the kernel's source reads from its crate's root:
//! `alloc`, and the `kernel` module, which `library_extension!` names through
//! `$crate`.
//! Its unit tests link the execution host of `kernel-test-host`, a
//! dev-dependency, so the product defines no test-only host.

#![no_std]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;
#[cfg(test)]
extern crate std;
// The test binary links the execution host of the test host only when a
// crate names it; nothing in the kernel does (design §2.8).
#[cfg(test)]
extern crate kernel_test_host as _;

/// The source directory of the kernel crate `fraktor-actor-kernel`, so that
/// `kernel.rs` and its child modules under `kernel/` resolve as they do
/// there. A `#[path]` on the `kernel` module itself would look for the
/// children beside `kernel.rs`. The kernel crate's own root names no test
/// host, so this root stays (#950).
///
/// `kernel_src` is a symbolic link to that directory, inside this
/// package: cargo-mutants does not follow a `#[path]` out of the package's
/// directory (it found no mutant that way, run 47388126866).
#[path = "kernel_src"]
mod kernel_crate {
  pub mod kernel;
}

pub use kernel_crate::kernel;
