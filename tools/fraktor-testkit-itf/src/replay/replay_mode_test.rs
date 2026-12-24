// SPDX-License-Identifier: Apache-2.0

use std::{env::VarError, ffi::OsString};

use super::ReplayMode;

#[test]
fn parses_cache_and_live_and_rejects_unknown_values() {
  assert_eq!(ReplayMode::parse("cache").expect("cache mode"), ReplayMode::Cache);
  assert_eq!(ReplayMode::parse("CACHE").expect("case-insensitive cache"), ReplayMode::Cache);
  assert_eq!(ReplayMode::parse("live").expect("live mode"), ReplayMode::Live);
  assert_eq!(ReplayMode::parse(" Live ").expect("trimmed live"), ReplayMode::Live);

  let err = ReplayMode::parse("bogus").expect_err("unknown mode must fail closed");
  assert!(err.to_string().contains("FRAKTOR_MBT_MODE"), "{err}");
  assert!(err.to_string().contains("bogus"), "{err}");
}

#[test]
fn env_resolution_defaults_when_missing_or_empty_and_fails_closed_on_non_unicode() {
  assert_eq!(ReplayMode::from_env_result(Err(VarError::NotPresent)).expect("missing defaults live"), ReplayMode::Live);
  assert_eq!(ReplayMode::from_env_result(Ok("  ".to_owned())).expect("empty defaults live"), ReplayMode::Live);
  assert_eq!(ReplayMode::from_env_result(Ok("cache".to_owned())).expect("cache env"), ReplayMode::Cache);

  let err = ReplayMode::from_env_result(Err(VarError::NotUnicode(OsString::from("bad"))))
    .expect_err("non-UTF-8 env var must fail closed");
  assert!(err.to_string().contains("non-UTF-8"), "{err}");
  assert!(err.to_string().contains("FRAKTOR_MBT_MODE"), "{err}");
}
