// SPDX-License-Identifier: Apache-2.0

//! Stable-Rust replay of minimized `config_parse` fuzz corpus and regression inputs (#1007).

use std::{fs, path::PathBuf, str::from_utf8};

use fraktor_config_domain::text::NestingBudget;
use fraktor_config_kernel::{value::ConfigValue, Config, ConfigError};

fn assert_parse_oracle(name: &str, text: &str, budget: NestingBudget) {
  match Config::parse_str_with_budget(text, budget) {
    | Ok(cfg) => assert!(cfg.to_string().starts_with('{'), "{name}: invalid JSON render"),
    | Err(ConfigError::Parse { .. } | ConfigError::WrongType { .. }) => {},
    | Err(other) => panic!("{name}: unexpected error kind: {other:?}"),
  }
  match ConfigValue::parse_str_with_budget(text, budget) {
    | Ok(val) => assert!(!val.render_json().is_empty(), "{name}: empty JSON render"),
    | Err(ConfigError::Parse { .. } | ConfigError::WrongType { .. }) => {},
    | Err(other) => panic!("{name}: unexpected error kind: {other:?}"),
  }
}

#[test]
fn replay_all_fuzz_regressions_on_stable_rust() {
  let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fuzz_regressions");
  let mut entries =
    fs::read_dir(&dir).expect("read dir").map(|e| e.expect("entry").path()).filter(|p| p.is_file()).collect::<Vec<_>>();
  entries.sort();
  assert!(!entries.is_empty(), "tests/fuzz_regressions/ must contain at least one corpus file");
  let budgets = [NestingBudget::new(32, 65_536, 16_384), NestingBudget::new(4, 64, 32)];
  for path in entries {
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("<unknown>");
    let bytes = fs::read(&path).expect("read regression input");
    let lossy = from_utf8(&bytes).map_or_else(|_| String::from_utf8_lossy(&bytes).into_owned(), str::to_owned);
    for budget in budgets {
      assert_parse_oracle(name, &lossy, budget);
    }
  }
  for sample in [
    &b"a.b.c.d.e.f { g.h.i { j = [1, 2, 3] } }"[..],
    &b"a = 1 x \"y\" -z\nb = [1] [{} {c = 2}]\nd = {} [1]"[..],
    &b"\"\"\"unclosed\n\"a\\uD800\" = $ ! @ #\na..b = 01\n\xff\xfe\xc0\x80"[..],
  ] {
    let lossy = String::from_utf8_lossy(sample);
    for budget in budgets {
      assert_parse_oracle("inline", &lossy, budget);
    }
  }
}
