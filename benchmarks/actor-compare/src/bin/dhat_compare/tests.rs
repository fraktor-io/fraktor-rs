// SPDX-License-Identifier: Apache-2.0

use super::{choose, parse, Options, BACKENDS, SCENARIOS};

fn parsed(args: &[&str]) -> Result<Options, String> {
  parse(args.iter().map(|arg| (*arg).to_owned()))
}

#[test]
fn reads_the_command_line() {
  let all = Options {
    implementation: None,
    scenario:       None,
    smoke:          false,
    output_dir:     "dhat-results".into(),
  };
  assert_eq!(parsed(&["--impl", "all", "--scenario", "all"]).as_ref(), Ok(&all));
  assert_eq!(parsed(&[]), Ok(all));
  let one = Options {
    implementation: Some("actix".into()),
    scenario:       Some("ping_pong".into()),
    smoke:          true,
    output_dir:     "x".into(),
  };
  assert_eq!(parsed(&["--impl", "actix", "--scenario", "ping_pong", "--smoke", "--output-dir", "x"]), Ok(one));
  for (args, reason) in [(&["--impl"][..], "--impl needs a value"), (&["--fast"], "unknown argument \"--fast\"")] {
    assert!(parsed(args).unwrap_err().contains(reason), "{args:?}");
  }
}

#[test]
fn chooses_one_or_all_and_names_what_is_known() {
  let names = |wanted| {
    let chosen = choose("scenario", SCENARIOS, |scenario| scenario.name, wanted)?;
    Ok::<_, String>(chosen.iter().map(|scenario| scenario.name).collect::<Vec<_>>())
  };
  assert_eq!(names(None).unwrap(), ["ping_pong", "single_sender", "four_senders"]);
  assert_eq!(names(Some("four_senders")).unwrap(), ["four_senders"]);
  let reason = names(Some("burst")).unwrap_err();
  assert_eq!(reason, "unknown scenario \"burst\"; expected all or one of ping_pong, single_sender, four_senders");
  assert_eq!(choose("implementation", BACKENDS, |(name, _)| name, None).unwrap().len(), 8);
}
