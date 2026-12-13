// SPDX-License-Identifier: Apache-2.0

//! Host integration test executing the `no_std_minimal` actor demo.

// Link the default std execution host so the kernel's host symbols resolve in this test binary.
extern crate fraktor_actor as _;

use fraktor_examples::no_std_minimal::run_no_std_demo;

#[test]
fn no_std_minimal_demo_runs_deterministically() {
  let lines = run_no_std_demo();
  assert_eq!(lines, vec!["t=0ms reading=42", "t=25ms reading=99", "terminated=true"]);
}
