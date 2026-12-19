// SPDX-License-Identifier: Apache-2.0
use super::passed_tests;

#[test]
fn passed_tests_sums_every_libtest_summary() {
  let stdout = "running 1840 tests\n\
                test kernel::a ... ok\n\
                test result: ok. 1657 passed; 0 failed; 183 ignored; 0 measured; 0 filtered out; finished in 10.04s\n\
                \n\
                test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n";
  assert_eq!(passed_tests(stdout), 1660);
}

#[test]
fn passed_tests_reads_a_filter_that_matched_nothing_as_zero() {
  let stdout = "running 0 tests\n\
                test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 1840 filtered out; finished in 0.00s\n";
  assert_eq!(passed_tests(stdout), 0);
}

#[test]
fn passed_tests_reads_an_unknown_format_as_zero() {
  assert_eq!(passed_tests("test outcome: 12 ok\n"), 0, "an unreadable summary is refused as no tests, never trusted");
}
