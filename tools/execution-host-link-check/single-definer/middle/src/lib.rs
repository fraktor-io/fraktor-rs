// SPDX-License-Identifier: Apache-2.0

//! A library built on the bundle that names none of its items, so that a
//! user of this crate reaches the bundle, and the host it defines, only
//! through it.

#![cfg_attr(not(feature = "std"), no_std)]

extern crate fraktor_actor as _;
