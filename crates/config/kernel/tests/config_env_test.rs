// SPDX-License-Identifier: Apache-2.0

//! Environment fallback, environment lists, and `CONFIG_FORCE_` overrides through an in-memory `EnvProvider`
//! (`HOCON.md:893-915,1534-1567` and `README.md` "Optional system or env variable overrides" of `config` v1.4.9, #1018).
//!
//! Tests and rows name the upstream `ConfigSubstitutionTest` or `ConfigTest` case that they cover. The documents are our
//! own. Values that the two documents leave open were observed on the published `com.typesafe:config:1.4.9`.

use std::collections::BTreeMap;

use fraktor_config_kernel::{render::RenderOptions, resolve::ResolveOptions, Config, ConfigError};
use fraktor_config_port::{EnvError, EnvProvider};

struct MemoryEnv(BTreeMap<String, String>);

impl MemoryEnv {
  fn new(variables: &[(&str, &str)]) -> Self {
    Self(variables.iter().map(|(name, value)| ((*name).to_owned(), (*value).to_owned())).collect())
  }
}

impl EnvProvider for MemoryEnv {
  fn get(&self, name: &str) -> Result<Option<String>, EnvError> {
    Ok(self.0.get(name).cloned())
  }

  fn names_with_prefix(&self, prefix: &str) -> Result<Vec<String>, EnvError> {
    Ok(self.0.keys().filter(|name| name.starts_with(prefix)).cloned().collect())
  }
}

/// The variables of every row below.
fn sample_env() -> MemoryEnv {
  MemoryEnv::new(&[
    ("REGION", "tokyo"),
    ("BLANK", ""),
    ("PEERS_0", "p0"),
    ("PEERS_1", "p1"),
    ("PORTS_0", "80"),
    ("PORTS_1", "81"),
    ("GAP_0", "g0"),
    ("GAP_2", "g2"),
    ("LATE_1", "l1"),
    ("node.name", "n1"),
    ("node.zone.id", "z1"),
    ("mixed", "scalar"),
    ("mixed.key", "nested"),
    ("seedNodes.0", "s0"),
    ("seedNodes.1", "s1"),
  ])
}

fn resolve(hocon: &str, options: ResolveOptions, env: &dyn EnvProvider) -> Result<Config, ConfigError> {
  Config::parse_str(hocon).unwrap_or_else(|error| panic!("{hocon}: {error}")).resolve_with_env(options, env)
}

fn resolve_sample(hocon: &str) -> Result<Config, ConfigError> {
  resolve(hocon, ResolveOptions::default(), &sample_env())
}

fn assert_resolves(rows: &[(&str, &str)]) {
  for (hocon, expected) in rows {
    let resolved = resolve_sample(hocon).unwrap_or_else(|error| panic!("{hocon}: {error}"));
    assert_eq!(resolved.to_string(), *expected, "{hocon}");
  }
}

fn assert_unresolved(rows: &[(&str, &str)]) {
  for (hocon, reference) in rows {
    match resolve_sample(hocon) {
      | Err(ConfigError::UnresolvedSubstitution { path, .. }) => assert_eq!(path, *reference, "{hocon}"),
      | other => panic!("{hocon}: {other:?}"),
    }
  }
}

#[test]
fn fallback_to_env() {
  assert_resolves(&[
    ("a = ${REGION}, b = ${?REGION}, c = ${?UNSET}", r#"{"a":"tokyo","b":"tokyo"}"#),
    ("a = ${BLANK}", r#"{"a":""}"#),
    ("a = ${?UNSET}${?REGION}-1, b = [${REGION}, ${?UNSET}]", r#"{"a":"tokyo-1","b":["tokyo"]}"#),
    ("a = osaka, a = ${?REGION}, b = osaka, b = ${?UNSET}", r#"{"a":"tokyo","b":"osaka"}"#),
    ("a.REGION = ${REGION}", r#"{"a":{"REGION":"tokyo"}}"#),
  ]);
}

#[test]
fn rendering_can_hide_fallback_and_override_values() {
  let hidden = RenderOptions::concise().with_show_env_variable_values(false);
  let config = resolve_sample("a = ${REGION}, b = ${GAP[]}, c = ${mixed}, d = public").expect("fallback");
  assert_eq!(
    config.render(hidden),
    r#"{"a":"<env variable>","b":["<env variable>"],"c":{"key":"<env variable>"},"d":"public"}"#
  );
  assert_eq!(config.get_value("a").expect("region").origin().description(), "env var REGION");
  let forced = overrides(&[("CONFIG_FORCE_http_token", "secret")]).expect("override");
  assert_eq!(forced.render(hidden), r#"{"http":{"token":"<env variable>"}}"#);
}

#[test]
fn no_fallback_to_env_if_values_are_null() {
  assert_resolves(&[
    ("REGION = null, a = ${REGION}, b = ${?REGION}", r#"{"REGION":null,"a":null,"b":null}"#),
    ("PEERS = null, a = ${PEERS[]}, b = ${?PEERS[]}", r#"{"PEERS":null,"a":null,"b":null}"#),
    ("node.name = null, a = ${node.name}", r#"{"a":null,"node":{"name":null}}"#),
  ]);
  let nulls = Config::parse_str("REGION = null").expect("nulls");
  let merged = Config::parse_str("a = ${REGION}").expect("a reference").with_fallback(&nulls);
  let resolved = merged.resolve_with_env(ResolveOptions::default(), &sample_env()).expect("null is a value");
  assert_eq!(resolved.to_string(), r#"{"REGION":null,"a":null}"#);
}

#[test]
fn every_value_in_the_tree_blocks_the_fallback() {
  assert_resolves(&[
    ("REGION = osaka, a = ${REGION}", r#"{"REGION":"osaka","a":"osaka"}"#),
    ("REGION { id = 1 }, a = ${REGION}", r#"{"REGION":{"id":1},"a":{"id":1}}"#),
    ("PEERS = [t], a = ${PEERS[]}", r#"{"PEERS":["t"],"a":["t"]}"#),
    ("PEERS = t, a = ${PEERS[]}", r#"{"PEERS":"t","a":"t"}"#),
    ("PEERS_0 = t, a = ${PEERS[]}", r#"{"PEERS_0":"t","a":["p0","p1"]}"#),
  ]);
}

#[test]
fn a_definition_without_a_value_blocks_the_fallback() {
  assert_resolves(&[
    ("REGION = ${?REGION}", "{}"),
    ("REGION = osaka, REGION = ${?REGION}", r#"{"REGION":"osaka"}"#),
    ("REGION = ${?b}, b = ${?REGION}", "{}"),
    ("PEERS += p9", r#"{"PEERS":["p9"]}"#),
    ("node = ${?node.name}", "{}"),
  ]);
  // Only the last definition of a field is what the field itself refers to.
  assert_resolves(&[
    ("REGION = ${?REGION}, REGION = ${?UNSET}", r#"{"REGION":"tokyo"}"#),
    ("node = v, node = ${node.name}", r#"{"node":"n1"}"#),
  ]);
  assert_unresolved(&[
    ("REGION = ${?UNSET}, a = ${REGION}", "REGION"),
    ("PEERS = ${?UNSET}, a = ${PEERS[]}", "PEERS[]"),
  ]);
  for hocon in ["REGION = ${REGION}", "a = ${REGION}, REGION = ${a}", "PEERS = ${PEERS[]}"] {
    let outcome = resolve_sample(hocon);
    assert!(matches!(outcome, Err(ConfigError::Cycle { .. })), "{hocon}: {outcome:?}");
  }
}

/// `b.x` has the append as its only definition, which `b = ${b}` does not change (`HOCON.md:738-746`).
#[test]
fn an_append_that_is_copied_blocks_the_fallback_as_well() {
  let env = MemoryEnv::new(&[("b.x", "from-env"), ("c", "from-env")]);
  for (hocon, expected) in [
    ("b.x += 3, 0 = ${?b.x}", r#"{"0":[3],"b":{"x":[3]}}"#),
    ("b.x += 3, b = ${b}, 0 = ${?b.x}", r#"{"0":[3],"b":{"x":[3]}}"#),
    ("b.x += 3, b = ${?b}, b = ${b}, 0 = ${?b.x}", r#"{"0":[3],"b":{"x":[3]}}"#),
    ("b.x += 3, a = ${b}, b = ${b}, 0 = ${?a.x}", r#"{"0":[3],"a":{"x":[3]},"b":{"x":[3]}}"#),
    ("b.x = ${?b.x} y, b = ${b}, b = {z = 1}, r = ${b.x}", r#"{"b":{"x":" y","z":1},"r":" y"}"#),
    // The append is the lower one of two definitions here, and the upper one has no value.
    ("c = ${?c} y, c = ${?unset}, 0 = ${?c}", r#"{"0":"from-env y","c":"from-env y"}"#),
  ] {
    let resolved = resolve(hocon, ResolveOptions::default(), &env).unwrap_or_else(|error| panic!("{hocon}: {error}"));
    assert_eq!(resolved.to_string(), expected, "{hocon}");
  }
}

#[test]
fn an_omitted_child_is_absent_in_the_resolved_parent() {
  let env = MemoryEnv::new(&[("p.c", "from-env"), ("n.k", "later"), ("p.c_0", "element")]);
  for (hocon, expected) in [
    ("p.c = ${?unset}, a = ${?p.c}", r#"{"a":"from-env","p":{}}"#),
    ("p.c = ${?unset}, a = ${p.c}, r = ${?p.c}", r#"{"a":"from-env","p":{},"r":"from-env"}"#),
    ("p.c = ${?p.c}, a = ${?p.c}", r#"{"p":{}}"#),
    ("p.c = ${?unset}, p.x = ${?p.c}, a = ${?p.c}", r#"{"p":{}}"#),
    ("p.c = ${?unset}, a = ${?p.c[]}", r#"{"p":{}}"#),
    ("n.k = ${?unset}, r = ${?n.k}", r#"{"n":{}}"#),
  ] {
    let resolved = resolve(hocon, ResolveOptions::default(), &env).unwrap_or_else(|error| panic!("{hocon}: {error}"));
    assert_eq!(resolved.to_string(), expected, "{hocon}");
  }
  let off = ResolveOptions::default().with_use_env_fallback(false);
  assert_eq!(resolve("p.c = ${?unset}, a = ${?p.c}", off, &env).expect("fallback off").to_string(), r#"{"p":{}}"#);
}

#[test]
fn the_first_read_depends_on_object_size_and_source_order() {
  let env = MemoryEnv::new(&[("q.c", "same-rank"), ("p.c", "first")]);
  let read = |doc: &str| {
    let config = resolve(doc, ResolveOptions::default(), &env).expect("optional reference");
    config.get_string("a").ok()
  };
  assert_eq!(read("q.c = ${?unset}, a = ${?q.c}").as_deref(), Some("same-rank"));
  assert_eq!(read("a = ${?q.c}, q.c = ${?unset}"), None);
  let twelve = "p.c = ${?unset}, a = ${?p.c}, z1=1,z2=1,z3=1,z4=1,z5=1,z6=1,z7=1,z8=1,z9=1,z10=1";
  assert_eq!(read(twelve).as_deref(), Some("first"));
  assert_eq!(read(&format!("{twelve}, z11=1")), None);
}

#[test]
fn a_parent_without_the_key_does_not_block_the_fallback() {
  assert_resolves(&[
    ("node = 1, a = ${node.name}", r#"{"a":"n1","node":1}"#),
    ("node = null, a = ${node.name}", r#"{"a":"n1","node":null}"#),
    ("node { port = 1 }, a = ${node.name}", r#"{"a":"n1","node":{"port":1}}"#),
    ("node = ${?UNSET}, a = ${node.name}", r#"{"a":"n1"}"#),
    ("node { port = 1 }, node = ${node.name}", r#"{"node":"n1"}"#),
  ]);
}

#[test]
fn throw_when_env_not_found() {
  assert_unresolved(&[("a = ${UNSET}", "UNSET"), ("a = ${PEERS}", "PEERS"), ("a = ${node.port}", "node.port")]);
}

#[test]
fn resolve_list_from_env_vars() {
  let resolved = resolve_sample("seeds = ${seedNodes}").expect("dotted names");
  assert_eq!(resolved.get_string_list("seeds"), Ok(vec!["s0".to_owned(), "s1".to_owned()]));
  assert_resolves(&[("seeds = [s] ${seedNodes}", r#"{"seeds":["s","s0","s1"]}"#)]);
}

#[test]
fn dots_in_variable_names_separate_keys() {
  assert_resolves(&[
    ("a = ${node.name}", r#"{"a":"n1"}"#),
    ("a = ${node}", r#"{"a":{"name":"n1","zone":{"id":"z1"}}}"#),
    ("a = {port = 1} ${node.zone}", r#"{"a":{"id":"z1","port":1}}"#),
    ("a = ${mixed}", r#"{"a":{"key":"nested"}}"#),
  ]);
  assert_unresolved(&[(r#"a = ${"node.name"}"#, r#""node.name""#)]);
}

#[test]
fn a_path_leads_through_a_value_of_the_environment() {
  assert_resolves(&[
    ("o = ${node}, a = ${o.zone.id}", r#"{"a":"z1","o":{"name":"n1","zone":{"id":"z1"}}}"#),
    ("o = {k = 1}, o = ${?REGION}, a = ${?o.k}", r#"{"o":"tokyo"}"#),
    ("o = ${PEERS[]}, a = ${?o.x}", r#"{"o":["p0","p1"]}"#),
  ]);
  assert_unresolved(&[("o = ${REGION}, a = ${o.x}", "o.x"), ("o = ${UNSET}, a = ${o.x}", "UNSET")]);
}

#[test]
fn env_variable_list_expansion() {
  let config = resolve_sample("peers = ${PEERS[]}, maybe = ${?PEERS[]}, none = ${?UNSET[]}, ports = ${PORTS[]}")
    .expect("environment lists");
  let peers = Ok(vec!["p0".to_owned(), "p1".to_owned()]);
  assert_eq!((config.get_string_list("peers"), config.get_string_list("maybe")), (peers.clone(), peers));
  assert_eq!(config.has_path("none"), Ok(false));
  assert_eq!(config.get_int_list("ports"), Ok(vec![80, 81]));
}

#[test]
fn env_variable_list_expansion_append() {
  assert_resolves(&[
    ("l = [x] ${?PEERS[]}", r#"{"l":["x","p0","p1"]}"#),
    ("l = ${?PEERS[]} [x]", r#"{"l":["p0","p1","x"]}"#),
    ("l = [x], l = ${?l} ${?PEERS[]}", r#"{"l":["x","p0","p1"]}"#),
    ("l = [x] ${?UNSET[]}", r#"{"l":["x"]}"#),
  ]);
}

#[test]
fn env_variable_list_expansion_required_undefined() {
  assert_unresolved(&[
    ("a = ${UNSET[]}", "UNSET[]"),
    ("a = ${LATE[]}", "LATE[]"),
    ("a = ${REGION[]}", "REGION[]"),
    // The suffix is for the name of a variable, not for a longer path.
    ("a = ${node.PEERS[]}", "node.PEERS[]"),
  ]);
  let message = resolve_sample("a = ${UNSET[]}").expect_err("nothing is set").to_string();
  assert!(message.contains("${UNSET[]}"), "{message}");
}

#[test]
fn a_list_ends_at_the_first_gap() {
  assert_resolves(&[("a = ${GAP[]}, b = ${?LATE[]}, c = [${?GAP[]}]", r#"{"a":["g0"],"c":[["g0"]]}"#)]);
}

#[test]
fn the_list_suffix_stands_at_the_end_of_the_path() {
  for reference in ["${PEERS[]}", "${ PEERS[]}", "${PEERS []}", "${PEERS[] }", "${?PEERS\t[]}", "${\"PEERS\"[]}"] {
    let resolved = resolve_sample(&format!("a = {reference}")).expect(reference);
    assert_eq!(resolved.to_string(), r#"{"a":["p0","p1"]}"#, "{reference}");
  }
  for reference in ["${[]}", "${?[]}", "${PEERS[ ]}", "${PEERS[0]}", "${PEERS[][]}", "${PEERS[]x}", "${PEERS[}"] {
    let parsed = Config::parse_str(&format!("a = {reference}"));
    assert!(matches!(parsed, Err(ConfigError::Parse { .. })), "{reference}: {parsed:?}");
  }
  assert_unresolved(&[(r#"a = ${"PEERS[]"}"#, r#""PEERS[]""#)]);
}

#[test]
fn the_list_suffix_is_part_of_a_reference() {
  let [plain, list] = ["a = ${UNSET}", "a = ${UNSET[]}"].map(|hocon| Config::parse_str(hocon).expect("a reference"));
  assert_ne!(plain, list);
  let partial = ResolveOptions::default().with_allow_unresolved(true);
  let kept = resolve("a = ${UNSET[]}, b = ${?UNSET[]}, c = ${PEERS[]}", partial, &sample_env()).expect("partial");
  assert_eq!(kept.to_string(), r#"{"a":${UNSET[]},"c":["p0","p1"]}"#);
}

#[test]
fn nothing_is_read_unless_the_fallback_is_on() {
  let parsed = Config::parse_str("a = ${?REGION}").expect("a reference");
  assert_eq!(parsed.resolve().expect("no provider").to_string(), "{}");
  let off = ResolveOptions::default().with_use_env_fallback(false);
  assert!(ResolveOptions::default().use_env_fallback() && !off.use_env_fallback());
  assert_eq!(parsed.resolve_with_env(off, &sample_env()).expect("fallback off").to_string(), "{}");
}

/// Answers every name, or fails.
struct SameAnswer(Result<Option<String>, EnvError>);

impl EnvProvider for SameAnswer {
  fn get(&self, _name: &str) -> Result<Option<String>, EnvError> {
    self.0.clone()
  }

  fn names_with_prefix(&self, _prefix: &str) -> Result<Vec<String>, EnvError> {
    self.0.clone().map(|_| vec!["other".to_owned()])
  }
}

#[test]
fn a_list_without_an_end_exceeds_the_step_budget() {
  let options = ResolveOptions::default().with_max_steps(50);
  let endless = SameAnswer(Ok(Some("v".to_owned())));
  assert_eq!(resolve("a = ${X[]}", options, &endless), Err(ConfigError::ExpansionExceeded { limit: 50 }));
  // A name without the prefix is not used.
  assert_eq!(resolve("a = ${X}", options, &endless).expect("a value").to_string(), r#"{"a":"v"}"#);
  assert_eq!(Config::from_env_overrides(&endless), Ok(Config::empty()));
}

#[test]
fn a_failure_of_the_environment_is_an_error() {
  let not_unicode = SameAnswer(Err(EnvError::NotUnicode { name: "BAD".to_owned() }));
  let expected = ConfigError::Env { reason: "environment variable 'BAD' is not valid Unicode".to_owned() };
  for hocon in ["a = ${BAD}", "a = ${?BAD}", "a = ${?BAD[]}", "o = ${?BAD}, a = ${?o.x}"] {
    assert_eq!(resolve(hocon, ResolveOptions::default(), &not_unicode), Err(expected.clone()), "{hocon}");
  }
  assert_eq!(resolve("BAD = 1, a = ${BAD}", ResolveOptions::default(), &not_unicode).map(|_| ()), Ok(()));
  assert_eq!(Config::from_env_overrides(&not_unicode), Err(expected.clone()));
  assert_eq!(expected.to_string(), "environment variable 'BAD' is not valid Unicode");
  assert_eq!(EnvError::Unavailable { reason: "denied".to_owned() }.to_string(), "environment cannot be read: denied");
}

fn overrides(variables: &[(&str, &str)]) -> Result<Config, ConfigError> {
  Config::from_env_overrides(&MemoryEnv::new(variables))
}

#[test]
fn env_variables_name_mangling() {
  for (name, expected) in [
    ("CONFIG_FORCE_port", r#"{"port":"1"}"#),
    ("CONFIG_FORCE_http_port", r#"{"http":{"port":"1"}}"#),
    ("CONFIG_FORCE_http_tls_port", r#"{"http":{"tls":{"port":"1"}}}"#),
    ("CONFIG_FORCE_http_idle__time__out", r#"{"http":{"idle-time-out":"1"}}"#),
    ("CONFIG_FORCE_http_idle___time___out", r#"{"http":{"idle_time_out":"1"}}"#),
    ("CONFIG_FORCE_http_idle__time___out", r#"{"http":{"idle-time_out":"1"}}"#),
    // Not a path expression, so nothing is quoted and a key may be empty.
    ("CONFIG_FORCE_a\"b.c\"d", r#"{"a\"b":{"c\"d":"1"}}"#),
    ("CONFIG_FORCE_http_", r#"{"http":{"":"1"}}"#),
    ("CONFIG_FORCE_", r#"{"":"1"}"#),
    ("config_force_port", "{}"),
    ("MY_CONFIG_FORCE_port", "{}"),
  ] {
    assert_eq!(overrides(&[(name, "1")]).expect(name).to_string(), expected, "{name}");
  }
  for name in ["CONFIG_FORCE_____", "CONFIG_FORCE_http_idle___time____out"] {
    match overrides(&[(name, "1")]) {
      | Err(ConfigError::BadPath { text, .. }) => assert_eq!(text, name),
      | other => panic!("{name}: {other:?}"),
    }
  }
  let too_deep = format!("CONFIG_FORCE_{}", "a_".repeat(64));
  assert!(matches!(overrides(&[(&too_deep, "1")]), Err(ConfigError::BadPath { .. })));
}

#[test]
fn a_longer_forced_path_wins_over_its_parent() {
  let forced =
    [("CONFIG_FORCE_a", "0"), ("CONFIG_FORCE_a_b", "1"), ("CONFIG_FORCE_a_b_c", "2"), ("CONFIG_FORCE_a_d", "3")];
  assert_eq!(overrides(&forced).expect("nested").to_string(), r#"{"a":{"b":{"c":"2"},"d":"3"}}"#);
}

#[test]
fn forced_overrides_win_over_a_configuration() {
  let forced =
    overrides(&[("CONFIG_FORCE_http_port", "8080"), ("CONFIG_FORCE_items_0", "${x}"), ("CONFIG_FORCE_items_1", "b")])
      .expect("overrides");
  let application = Config::parse_str("http { port = 80, host = h }, items = [z], url = ${http.host}\":\"${http.port}")
    .expect("an application");
  let resolved = forced.with_fallback(&application).resolve().expect("resolves");
  assert_eq!((resolved.get_int("http.port"), resolved.get_string("url")), (Ok(8080), Ok("h:8080".to_owned())));
  assert_eq!(resolved.get_string_list("items"), Ok(vec!["${x}".to_owned(), "b".to_owned()]));
}
