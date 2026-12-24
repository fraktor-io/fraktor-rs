// SPDX-License-Identifier: Apache-2.0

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
