// SPDX-License-Identifier: Apache-2.0

use super::*;

fn suites(args: &str) -> Result<&'static [Suite], String> {
  parse(args.split_whitespace().map(str::to_owned)).map(|options| options.suites)
}

#[test]
fn the_classic_suite_is_the_default() {
  assert_eq!(suites("--smoke --trial ping_pong"), Ok(&[Suite::Classic][..]));
}

#[test]
fn a_suite_is_chosen_by_name() {
  assert_eq!(suites("--suite classic"), Ok(&[Suite::Classic][..]));
  assert_eq!(suites("--suite typed --smoke"), Ok(&[Suite::Typed][..]));
  assert_eq!(suites("--suite all"), Ok(&[Suite::Classic, Suite::Typed][..]));
  for suite in [Suite::Classic, Suite::Typed] {
    assert_eq!(Suite::select(suite.id()), Some(&[suite][..]));
  }
}

#[test]
fn an_unknown_or_missing_suite_is_refused() {
  assert_eq!(suites("--suite stream"), Err(format!("unknown suite \"stream\"\n{USAGE}")));
  assert_eq!(suites("--suite"), Err(format!("--suite needs a value\n{USAGE}")));
}
