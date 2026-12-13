//! Mentioning `alloc::sync::Arc` in doc comments is allowed.

use alloc::sync::Arc;
use alloc::sync::{Weak, Arc as Shared};

pub struct BadHolder;
