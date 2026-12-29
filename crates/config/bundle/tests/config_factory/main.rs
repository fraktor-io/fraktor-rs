// SPDX-License-Identifier: Apache-2.0

//! Files and layers of a loaded configuration (`README.md:219-295,669-685` and `HOCON.md:1053-1182` of `config`
//! v1.4.9, #1023).
//!
//! A test that names an upstream case covers the behavior of that case in `PublicApiTest` or `ConfigTest`. The
//! documents are our own. Only the files in `pekko/` are the `reference.conf` files of Apache Pekko v2.0.0, unchanged.
//! What the documentation leaves open was observed on the published `com.typesafe:config:1.4.9`.

mod config_load_layering_mbt_test;
mod mbt_support_test;

#[cfg(unix)]
use std::os::unix::fs::symlink;
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{self, Command},
  time::Duration,
};

use fraktor_config::{ConfigFactory, LoadOptions, ParseOptions};
#[cfg(unix)]
use fraktor_config_domain::include::IncludePathPolicy;
#[cfg(unix)]
use fraktor_config_kernel::include::IncludeOptions;
use fraktor_config_kernel::{resolve::ResolveOptions, Config, ConfigError};
use fraktor_config_port::SourceSyntax;

/// A directory with files that is gone after the test.
struct Tree(PathBuf);

impl Tree {
  fn new(name: &str, files: &[(&str, &str)]) -> Self {
    let tree = Self(env::temp_dir().join(format!("fraktor-config-factory-{}-{name}", process::id())));
    fs::create_dir_all(&tree.0).expect("create the tree");
    for (file, text) in files {
      let path = tree.path(file);
      fs::create_dir_all(path.parent().expect("a file has a directory")).expect("create a directory");
      fs::write(path, text).expect("write a file");
    }
    tree
  }

  fn path(&self, name: &str) -> PathBuf {
    self.0.join(name)
  }

  fn parse(&self, file: &str) -> Config {
    ConfigFactory::parse_file(self.path(file)).unwrap_or_else(|error| panic!("{file}: {error}"))
  }

  /// Loads the application of this directory over `references`.
  fn load(&self, references: &[&str], options: LoadOptions) -> Result<Config, ConfigError> {
    let factory = ConfigFactory::new();
    let register = |factory: ConfigFactory, (index, text): (usize, &&str)| {
      factory.register_reference(format!("module-{index}"), *text)
    };
    references.iter().enumerate().fold(factory, register).load_with(&options.directory(&self.0))
  }
}

impl Drop for Tree {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.0).expect("remove the tree");
  }
}

const CHILD: &str = "FRAKTOR_CONFIG_FACTORY_TEST_CHILD";

/// Runs `body` in a child process with `variables` and the working directory `directory`, which a process cannot
/// change for itself safely.
fn in_child(test: &str, directory: &Path, variables: &[(&str, &str)], body: impl FnOnce()) {
  if env::var_os(CHILD).is_some() {
    return body();
  }
  let mut child = Command::new(env::current_exe().expect("the path of this test"));
  child.args(["--exact", test, "--nocapture", "--include-ignored"]).env(CHILD, "1");
  let output = child.current_dir(directory).envs(variables.iter().copied()).output().expect("run the child process");
  let report = [output.stdout, output.stderr].map(|text| String::from_utf8_lossy(&text).into_owned()).concat();
  assert!(output.status.success() && report.contains("1 passed"), "{report}");
}

fn with_environment(test: &str, variables: &[(&str, &str)], body: impl FnOnce()) {
  in_child(test, Path::new("."), variables, body);
}

/// Checks the values of `config` as text. `-` stands for no value.
fn assert_values(config: &Config, expected: &[(&str, &str)]) {
  for (path, value) in expected {
    let actual = match config.get_string(path) {
      | Err(ConfigError::Missing { .. }) => "-".to_owned(),
      | actual => actual.unwrap_or_else(|error| panic!("{path}: {error}")),
    };
    assert_eq!(actual, *value, "{path}");
  }
}

fn failure(result: Result<Config, ConfigError>) -> String {
  result.expect_err("the load must fail").to_string()
}

/// `PublicApiTest.basicLoadAndGet`
#[test]
fn a_load_reads_the_application_and_the_environment() {
  with_environment("a_load_reads_the_application_and_the_environment", &[("FRAKTOR_USER", "ada")], || {
    let text = "server { port = 80, timeout = 500ms, user = ${FRAKTOR_USER} }";
    let config = Tree::new("basic", &[("application.conf", text)]).load(&[], LoadOptions::new()).expect("a load");
    assert_values(&config, &[("server.port", "80"), ("server.user", "ada")]);
    assert_eq!(config.get_config("server").and_then(|server| server.get_int("port")), Ok(80));
    assert_eq!(config.get_duration("server.timeout"), Ok(Duration::from_millis(500)));
  });
}

/// `PublicApiTest.noSystemVariables`
#[test]
fn the_environment_can_be_left_out() {
  with_environment("the_environment_can_be_left_out", &[("FRAKTOR_USER", "ada")], || {
    let tree = Tree::new("no-system", &[("application.conf", "user = ${?FRAKTOR_USER}")]);
    let parsed = ConfigFactory::parse_file_any_syntax(tree.path("application")).expect("a file");
    assert_values(&parsed.resolve().expect("an optional substitution"), &[("user", "-")]);
    let options = LoadOptions::new().resolve_options(ResolveOptions::new().with_use_env_fallback(false));
    assert_values(&tree.load(&[], options).expect("a load"), &[("user", "-")]);
  });
}

fn both_formats(name: &str) -> Tree {
  Tree::new(name, &[("application.json", r#"{"both": "json", "j": 1}"#), ("application.conf", "both = conf, c = 1")])
}

/// `PublicApiTest.canLimitLoadToJson`
#[test]
fn a_load_can_be_limited_to_json() {
  let options = LoadOptions::new().parse_options(ParseOptions::new().syntax(SourceSyntax::Json));
  let config = both_formats("json").load(&["r = 1"], options).expect("a load");
  assert_values(&config, &[("both", "json"), ("j", "1"), ("c", "-"), ("r", "1")]);
}

/// `PublicApiTest.canLimitLoadToConf`
#[test]
fn a_load_can_be_limited_to_hocon() {
  let options = LoadOptions::new().parse_options(ParseOptions::new().syntax(SourceSyntax::Conf));
  let config = both_formats("conf").load(&["r = 1"], options).expect("a load");
  assert_values(&config, &[("both", "conf"), ("j", "-"), ("c", "1"), ("r", "1")]);
}

/// `PublicApiTest.allowMissing`
#[test]
fn a_missing_file_is_empty_unless_it_is_asked_for() {
  let tree = Tree::new("missing", &[("folder.conf/inner", "")]);
  for file in ["nothing.conf", "nowhere/nothing.conf"] {
    assert!(tree.parse(file).root().is_empty(), "{file}");
    let result = ConfigFactory::parse_file_with(tree.path(file), &ParseOptions::new().allow_missing(false));
    let message = failure(result);
    assert!(message.contains(file) && message.contains("does not exist"), "{message}");
  }
  // What exists and cannot be read is not missing.
  assert!(matches!(ConfigFactory::parse_file(tree.path("folder.conf")), Err(ConfigError::Include { .. })));
}

/// `PublicApiTest.allowMissingFileAnySyntax`
#[test]
fn a_basename_without_a_file_is_empty_unless_it_is_asked_for() {
  let tree = Tree::new("missing-any", &[("only.json", r#"{"j": 1}"#)]);
  assert!(ConfigFactory::parse_file_any_syntax(tree.path("nothing")).expect("allowed").root().is_empty());
  let required = ParseOptions::new().allow_missing(false);
  assert!(failure(ConfigFactory::parse_file_any_syntax_with(tree.path("nothing"), &required)).contains("not exist"));
  let only = ConfigFactory::parse_file_any_syntax_with(tree.path("only"), &required).expect("one format is enough");
  assert_values(&only, &[("j", "1")]);
}

/// `PublicApiTest.allowMissingResourcesAnySyntax`, with a directory in the place of the class path.
#[test]
fn a_load_without_an_application_is_the_references_unless_it_is_asked_for() {
  let tree = Tree::new("missing-application", &[]);
  assert_values(&tree.load(&["a = 1"], LoadOptions::new()).expect("a load"), &[("a", "1")]);
  let required = LoadOptions::new().parse_options(ParseOptions::new().allow_missing(false));
  assert!(failure(tree.load(&["a = 1"], required)).contains("does not exist"));
}

/// `PublicApiTest.includesCanBeMissingThoughFileCannot`
#[test]
fn an_include_can_be_missing_though_the_file_cannot() {
  let tree = Tree::new("missing-include", &[("main.conf", "include \"nothing\"\na = 1")]);
  for allowed in [true, false] {
    let config = ConfigFactory::parse_file_with(tree.path("main.conf"), &ParseOptions::new().allow_missing(allowed));
    assert_values(&config.expect("the file exists"), &[("a", "1")]);
  }
}

/// `PublicApiTest.includersAreUsedWithFiles` and `ConfigTest.test07IncludingResourcesFromFiles`
#[test]
fn a_file_includes_what_lies_beside_it() {
  let files = [
    ("main.conf", "name { include \"part\" }\ninclude \"exact.conf\"\ninclude \"sub/data.json\"\ninclude \"nothing\""),
    ("part.json", r#"{"both": "json", "j": 1}"#),
    ("part.conf", "both = conf"),
    ("exact.conf", "exact = 1"),
    ("exact.json", r#"{"exact": 2, "wrong": 1}"#),
    ("sub/data.json", r#"{"data": 1}"#),
  ];
  let config = Tree::new("includes", &files).parse("main.conf");
  let expected = [("name.both", "conf"), ("name.j", "1"), ("exact", "1"), ("wrong", "-"), ("data", "1")];
  assert_values(&config, &expected);
}

/// `PublicApiTest.includersAreUsedRecursivelyWithFiles`
#[test]
fn an_included_file_includes_what_lies_beside_itself() {
  let files = [
    ("main.conf", "include \"letters/a\""),
    ("letters/a.conf", "a = 1, include \"numbers/1.conf\""),
    ("letters/numbers/1.conf", "one = 1, include \"2\", include \"../b\""),
    ("letters/numbers/2.json", r#"{"two": 1}"#),
    ("letters/b.conf", "b = 1"),
    ("b.conf", "wrong = 1"),
  ];
  let config = Tree::new("recursive", &files).parse("main.conf");
  assert_values(&config, &[("a", "1"), ("one", "1"), ("two", "1"), ("b", "1"), ("wrong", "-")]);
}

/// `PublicApiTest.anySyntax`
#[test]
fn a_basename_stands_for_every_format_and_a_full_name_for_one() {
  let tree = both_formats("any");
  let any = |name: &str, options: &ParseOptions| ConfigFactory::parse_file_any_syntax_with(tree.path(name), options);
  let default = ParseOptions::new();
  let both = any("application", &default).expect("two files");
  assert_values(&both, &[("both", "conf"), ("j", "1"), ("c", "1")]);
  assert_values(&any("application.json", &default).expect("a file"), &[("both", "json"), ("c", "-")]);
  let conf = ParseOptions::new().syntax(SourceSyntax::Conf);
  assert_values(&any("application.json", &conf).expect("JSON is HOCON"), &[("both", "json"), ("c", "-")]);
  let json = ParseOptions::new().syntax(SourceSyntax::Json);
  assert!(matches!(any("application.conf", &json), Err(ConfigError::Parse { .. })));
}

#[test]
fn a_file_without_a_known_extension_is_hocon() {
  let tree = Tree::new("extension", &[("a.txt", "a = 1"), ("plain", "a = 1"), ("a.json", "a = 1")]);
  for file in ["a.txt", "plain"] {
    assert_values(&tree.parse(file), &[("a", "1")]);
  }
  assert!(matches!(ConfigFactory::parse_file(tree.path("a.json")), Err(ConfigError::Parse { .. })));
  let conf = ParseOptions::new().syntax(SourceSyntax::Conf);
  assert_values(&ConfigFactory::parse_file_with(tree.path("a.json"), &conf).expect("HOCON"), &[("a", "1")]);
}

/// `PublicApiTest.loadEnvironmentVariablesOverridesIfConfigured`
#[test]
fn forced_variables_count_only_when_the_caller_opts_in() {
  let test = "forced_variables_count_only_when_the_caller_opts_in";
  with_environment(test, &[("CONFIG_FORCE_b", "5"), ("CONFIG_FORCE_gap", "5")], || {
    let tree = Tree::new("forced", &[("application.conf", "b = 2")]);
    let reference = "b = 1, copy = ${b}";
    let options = LoadOptions::new().override_with_env_vars(true);
    let forced = tree.load(&[reference], options.clone()).expect("a load");
    assert_values(&forced, &[("b", "5"), ("copy", "5"), ("gap", "5")]);
    let not_forced = tree.load(&[reference], LoadOptions::new()).expect("a load");
    assert_values(&not_forced, &[("b", "2"), ("copy", "2"), ("gap", "-")]);
    // A forced value does not complete a reference either.
    assert!(failure(tree.load(&["copy = ${gap}"], options)).starts_with("reference.conf of module-0"));
  });
}

/// `ConfigTest.testLoadWithEnvSubstitutions`
#[test]
fn forced_names_override_the_references() {
  let forced =
    [("CONFIG_FORCE_42__a", "1"), ("CONFIG_FORCE_a_b_c", "2"), ("CONFIG_FORCE_a__c", "3"), ("CONFIG_FORCE_a___c", "4")];
  with_environment("forced_names_override_the_references", &forced, || {
    let options = LoadOptions::new().override_with_env_vars(true);
    let reference = "42-a = 0, a.b.c = 0, a-c = 0, a_c = 0, kept = 0";
    let config = Tree::new("forced-names", &[]).load(&[reference], options).expect("a load");
    assert_values(&config, &[("42-a", "1"), ("a.b.c", "2"), ("a-c", "3"), ("a_c", "4"), ("kept", "0")]);
    assert_values(&config, &[("CONFIG_FORCE_a_b_c", "-")]);
  });
}

/// `PublicApiTest.missingOverrideFileFails`
#[test]
fn an_application_file_replaces_the_directory_and_has_to_exist() {
  let tree = Tree::new("file", &[("application.conf", "wrong = 1"), ("other.conf", "a = 1")]);
  let file = |name: &str| LoadOptions::new().application_file(tree.path(name));
  assert_values(&tree.load(&[], file("other.conf")).expect("a load"), &[("a", "1"), ("wrong", "-")]);
  assert!(failure(tree.load(&[], file("nothing.conf"))).contains("does not exist"));
}

/// `PublicApiTest.fileIncludeStatements`: `file()` starts at the directory of the file that is loaded.
#[test]
fn a_file_include_is_not_relative_to_its_includer() {
  let files = [
    ("main.conf", "base = 1, include file(\"sub/foo.conf\")"),
    ("sub/foo.conf", "foo = 1, include \"bar.conf\", include file(\"bar-file.conf\")"),
    ("sub/bar.conf", "bar = 1"),
    ("sub/bar-file.conf", "wrong = 1"),
  ];
  let config = Tree::new("file-include", &files).parse("main.conf");
  assert_values(&config, &[("base", "1"), ("foo", "1"), ("bar", "1"), ("wrong", "-")]);
}

/// `PublicApiTest.applicationConfCanOverrideReferenceConf`
#[test]
fn an_application_overrides_what_a_reference_substitutes() {
  let tree = Tree::new("override", &[("application.conf", "b = overridden")]);
  let config = tree.load(&["a = ${b}, b = b, c = ${?d}"], LoadOptions::new()).expect("a load");
  assert_values(&config, &[("a", "overridden"), ("b", "overridden"), ("c", "-")]);
}

/// `PublicApiTest.referenceConfMustResolveIndependently`
#[test]
fn an_application_does_not_complete_a_reference() {
  let tree = Tree::new("independent", &[("application.conf", "b = 1, own = ${nothing}")]);
  let references = ["fine = 1", "\na = ${b}"];
  let unresolved = LoadOptions::new().resolve_options(ResolveOptions::new().with_allow_unresolved(true));
  for options in [LoadOptions::new(), unresolved.clone()] {
    match tree.load(&references, options) {
      | Err(ConfigError::UnresolvedSubstitution { origin, path }) => {
        assert_eq!((origin.to_string().as_str(), path.as_str()), ("reference.conf of module-1: 2", "b"));
      },
      | other => panic!("expected the substitution of the reference, got {other:?}"),
    }
  }
  assert!(!tree.load(&["fine = 1"], unresolved).expect("the application may stay unresolved").is_resolved());
}

#[test]
fn references_complete_each_other_and_the_first_one_wins() {
  let tree = Tree::new("stack", &[]);
  for references in [["a = ${b}, w = 1", "b = 1, w = 2"], ["b = 1, w = 1", "a = ${b}, w = 2"]] {
    let config = tree.load(&references, LoadOptions::new()).expect("a load");
    assert_values(&config, &[("a", "1"), ("w", "1")]);
  }
}

/// `ConfigTest.test04LoadAkkaReference`, with files of Pekko. Cluster Sharding reads settings of the other two
/// (`cluster-sharding/src/main/resources/reference.conf:370,402`), so it does not resolve alone.
#[test]
fn the_references_of_pekko_load_together() {
  let sharding = include_str!("pekko/cluster-sharding.conf");
  let references = [sharding, include_str!("pekko/cluster-tools.conf"), include_str!("pekko/distributed-data.conf")];
  let tree = Tree::new("pekko", &[("application.conf", "pekko.cluster.singleton.singleton-name = mine")]);
  assert!(failure(tree.load(&[sharding], LoadOptions::new())).contains("${pekko.cluster."));
  let config = tree.load(&references, LoadOptions::new()).expect("a load");
  assert_values(
    &config,
    &[
      ("pekko.cluster.sharding.guardian-name", "sharding"),
      ("pekko.cluster.sharding.coordinator-singleton.singleton-name", "mine"),
      ("pekko.cluster.singleton-proxy.singleton-name", "mine"),
      ("pekko.cluster.sharding.distributed-data.max-delta-elements", "5"),
      ("pekko.cluster.distributed-data.max-delta-elements", "500"),
    ],
  );
  let interval = config.get_duration("pekko.cluster.sharding.distributed-data.gossip-interval");
  assert_eq!(interval, Ok(Duration::from_secs(2)));
}

/// `ConfigTest.test05LoadPlayApplicationConf`: comments, keys with odd characters, and values without quotes.
#[test]
fn an_application_can_look_like_a_properties_file() {
  let text = "# Application\napplication.name=blog\n%prod.application.mode=prod\nblog.title=Still one more blog\n\
    // Dates\ndate.format=yyyy-MM-dd\n%test.db.url=\"jdbc:h2:mem:play\"\n";
  let tree = Tree::new("properties", &[("application.conf", text)]);
  let config = tree.load(&[], LoadOptions::new()).expect("a load");
  let expected = [
    ("%prod.application.mode", "prod"),
    ("application.name", "blog"),
    ("blog.title", "Still one more blog"),
    ("date.format", "yyyy-MM-dd"),
    ("%test.db.url", "jdbc:h2:mem:play"),
  ];
  assert_values(&config, &expected);
}

#[test]
fn a_load_without_options_reads_the_working_directory() {
  let tree = both_formats("working-directory");
  in_child("a_load_without_options_reads_the_working_directory", &tree.0, &[("CONFIG_FORCE_c", "5")], || {
    let config = ConfigFactory::new().register_reference("module", "r = 1, c = 2").load().expect("a load");
    assert_values(&config, &[("both", "conf"), ("j", "1"), ("c", "1"), ("r", "1")]);
    assert_values(&ConfigFactory::parse_file("application.json").expect("a file"), &[("both", "json")]);
  });
}

#[test]
fn a_parsed_application_can_be_layered_without_files() {
  with_environment("a_parsed_application_can_be_layered_without_files", &[("FRAKTOR_USER", "ada")], || {
    let factory = ConfigFactory::new().register_reference("module", "a = ${b}, b = 1");
    let layer = |text: &str| factory.layer(&Config::parse_str(text).expect("a document"));
    assert_values(&layer("b = 2").expect("two layers"), &[("a", "2")]);
    assert!(matches!(layer("u = ${FRAKTOR_USER}"), Err(ConfigError::UnresolvedSubstitution { .. })));
  });
}

/// A link may lead to the file that the caller names, and a file that it includes stays in the directory.
#[cfg(unix)]
#[test]
fn only_included_files_have_to_lie_in_the_directory() {
  let files = [
    ("other/real.conf", "a = 1, include \"beside\""),
    ("other/secret.conf", "secret = 1"),
    ("main/beside.conf", "b = 1"),
  ];
  let tree = Tree::new("links", &files);
  symlink("../other/real.conf", tree.path("main/application.conf")).expect("create a link");
  assert_values(&tree.parse("main/application.conf"), &[("a", "1"), ("b", "1")]);
  symlink("../other/secret.conf", tree.path("main/leak.conf")).expect("create a link");
  fs::write(tree.path("main/bad.conf"), "include \"leak\"").expect("write a file");
  assert!(failure(ConfigFactory::parse_file(tree.path("main/bad.conf"))).contains("outside of the root"));
  let anywhere = IncludeOptions::new().with_path_policy(IncludePathPolicy::AllowOutsideRoot);
  let opted_in = ParseOptions::new().include_options(anywhere);
  let config = ConfigFactory::parse_file_with(tree.path("main/bad.conf"), &opted_in).expect("the caller opted in");
  assert_values(&config, &[("secret", "1")]);
}
