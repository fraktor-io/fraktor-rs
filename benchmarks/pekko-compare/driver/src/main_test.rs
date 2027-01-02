// SPDX-License-Identifier: Apache-2.0

use super::*;

const ALL: [Suite; 5] = [Suite::Classic, Suite::Typed, Suite::Stream, Suite::Tail, Suite::Cold];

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
  assert_eq!(suites("--suite stream"), Ok(&[Suite::Stream][..]));
  assert_eq!(suites("--suite tail --smoke"), Ok(&[Suite::Tail][..]));
  assert_eq!(suites("--suite cold"), Ok(&[Suite::Cold][..]));
  assert_eq!(suites("--suite all"), Ok(&ALL[..]));
  for suite in ALL {
    assert_eq!(Suite::select(suite.id()), Some(&[suite][..]));
  }
}

#[test]
fn an_unknown_or_missing_suite_is_refused() {
  assert_eq!(suites("--suite streams"), Err(format!("unknown suite \"streams\"\n{USAGE}")));
  assert_eq!(suites("--suite"), Err(format!("--suite needs a value\n{USAGE}")));
}
