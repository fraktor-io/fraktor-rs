// SPDX-License-Identifier: Apache-2.0

//! Stable-Rust replay of minimized `config_parse` (#1007, #1024) and `config_resolve` (#3178) fuzz inputs.

use std::{fs, path::PathBuf, str::from_utf8};

use fraktor_config_domain::text::NestingBudget;
use fraktor_config_kernel::{
  render::RenderOptions,
  resolve::ResolveOptions,
  value::{ConfigValue, Unresolved},
  Config, ConfigError,
};

/// Text rendered with any options parses back to a tree that resolves alike, and a resolved tree comes back equal.
/// Parsing drops the layers of an unresolved merge that no lookup can reach, so only the second tree renders alike.
fn assert_render_round_trip(config: &Config) {
  // Indentation, comments, and escapes make the text longer than the input, so its budget is roomy.
  let budget = NestingBudget::new(64, 1 << 30, 1 << 24);
  let parse = |text: &str| Config::parse_str_with_budget(text, budget).expect("rendered text parses");
  let resolved = config.resolve_with(ResolveOptions::new().with_max_bytes(65_536).with_max_steps(2048)).ok();
  let concise = parse(&config.render(RenderOptions::concise())).to_string();
  for bits in 0..8u8 {
    let [formatted, origin_comments, json] = [1, 2, 4].map(|bit| bits & bit != 0);
    let options =
      RenderOptions::concise().with_formatted(formatted).with_origin_comments(origin_comments).with_json(json);
    let text = config.render(options);
    let again = parse(&text);
    assert!(!config.is_resolved() || again == *config, "{options:?}\n{text}");
    assert_eq!(again.to_string(), concise, "{options:?}\n{text}");
    assert!(resolved.as_ref().is_none_or(|resolved| again.resolve().as_ref() == Ok(resolved)), "{options:?}\n{text}");
  }
}

fn assert_parse_oracle(name: &str, text: &str, budget: NestingBudget) {
  match Config::parse_str_with_budget(text, budget) {
    | Ok(cfg) => {
      assert!(cfg.to_string().starts_with('{'), "{name}: invalid JSON render");
      assert_render_round_trip(&cfg);
    },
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
    &b"a = 1.50, b = ${a}\"\"${?a} 007${a}, include\"\" = 1e999, \"include\" = -1e999, c = ${?no} \"\" x"[..],
    &b"10 = [9223372036854775808, -0.0], 9 = {}, 9 = ${?a} {b = 1}, 9 = ${?c}, a += {d = ${?a}[2]}, \"\" = \"\"\"q\"\"\"\"\""[..],
    &b"a = [x] {1 = 1, 1 = ${?b}, 2 = {}} [y], b = 7, c {d = 1, d = ${?a}} {d = 2, d = {e = 3}}"[..],
    &b"\"\"\"unclosed\n\"a\\uD800\" = $ ! @ #\na..b = 01\n\xff\xfe\xc0\x80"[..],
  ] {
    let lossy = String::from_utf8_lossy(sample);
    for budget in budgets {
      assert_parse_oracle("inline", &lossy, budget);
    }
  }
}

// The document that the `config_resolve` fuzz target builds from `h3L/////YGlzc3IAAAAwug==` (#3178).
#[test]
fn partial_resolution_of_a_recursive_path_lookup_never_grows_a_path() {
  let cfg = Config::parse_str("k2 = ${?k7}\nk7 = ${k0.k1}\nk3 = ${k2} \"s\"\nk0 = ${k2.k0}\n").unwrap();
  let options = ResolveOptions::default().with_max_bytes(4096).with_max_steps(256).with_max_depth(32);
  let strict = cfg.resolve_with(options);
  assert!(
    matches!(strict, Err(ConfigError::UnresolvedSubstitution { ref path, .. }) if path == "k2.k0"),
    "strict={strict:?}"
  );
  // `${?k7}` is a link of the cycle, so it counts as a missing value and nothing fails (#3186).
  let partial = cfg.resolve_with(options.with_allow_unresolved(true)).expect("partial resolve");
  for (key, kept) in [("k0", "k2.k0"), ("k2", "k0.k1"), ("k7", "k0.k1")] {
    let value = partial.root().get(key);
    assert!(
      matches!(value, Some(ConfigValue::Unresolved(Unresolved::Substitution { path, .. })) if path.render() == kept),
      "{key}={value:?}"
    );
  }
}
