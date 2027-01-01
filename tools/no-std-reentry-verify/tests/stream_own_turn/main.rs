// SPDX-License-Identifier: Apache-2.0

//! #3966: how the actor of a stream island recognizes its own turn, on a host that names its contexts, on one where
//! only the boundary does, and on one where nothing does. The kernel of the actors is built without `std` here.

#![cfg(not(feature = "std"))]

mod hosted_island;
mod own_turn_mbt;
mod own_turn_test;
