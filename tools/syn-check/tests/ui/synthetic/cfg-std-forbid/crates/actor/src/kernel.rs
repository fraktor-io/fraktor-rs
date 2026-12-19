pub mod clock;
mod suppressed;

use std::time::Duration;

#[cfg_attr(all(), path = "kernel/attr/leaf.rs")]
mod aliased;

mod timer;
