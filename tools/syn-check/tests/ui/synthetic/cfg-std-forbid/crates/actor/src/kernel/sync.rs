//! Canonical kernel sync alias file is exempt from alloc::sync::Arc ban.

use alloc::sync::Arc;
use alloc::sync::Weak;

pub struct SyncHolder;
