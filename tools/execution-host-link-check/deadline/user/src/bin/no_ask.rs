// SPDX-License-Identifier: Apache-2.0

//! Names the host, starts a system, and never asks. With the feature
//! `blocking-api`, the system's start reads the deadline timer, so a binary
//! without one must fail to link naming the deadline symbol, although it
//! never asks: control (iii). Without the feature, nothing refers to it.

#[path = "../hosts.rs"]
mod hosts;

fn main() {
  hosts::print_host_and_start();
}
