// SPDX-License-Identifier: Apache-2.0

//! Zero-dependency fixed-seed property-based testing support with shrinking and
//! failing-sequence persistence and replay.

pub mod boundary;
pub mod corpus;
pub mod rng;
pub mod runner;
pub mod shrink;
