// SPDX-License-Identifier: Apache-2.0

//! Included documents from real directories and the environment of a real process (`HOCON.md:1053-1182` and "Note on
//! Windows and case sensitivity of environment variables" of `config` v1.4.9, #1022).
//!
//! The first four tests are the cases of the upstream `UtilTest` that the inventory assigns to this crate. The
//! documents are our own. What `HOCON.md` leaves open was observed on the published `com.typesafe:config:1.4.9`.

// The replay needs symbolic links, which other platforms allow only with a privilege.
#[cfg(unix)]
mod config_include_sandbox_mbt_test;
#[cfg(unix)]
mod mbt_support_test;

#[cfg(unix)]
use std::os::unix::{ffi::OsStrExt, fs::symlink};
use std::{
  env,
  ffi::OsStr,
  fs,
  path::{Path, PathBuf},
  process::{self, Command},
};

use fraktor_config_adaptor_std::{FsIncludeResolver, StdEnvProvider};
use fraktor_config_kernel::{
  include::{request_for, IncludeOptions},
  resolve::ResolveOptions,
  Config, ConfigError,
};
#[cfg(unix)]
use fraktor_config_port::EnvError;
use fraktor_config_port::{
  ConfigSource, EnvProvider, IncludeError, IncludeKind, IncludeOutcome, IncludeResolver, SourceSyntax,
};

/// A directory with files that is gone after the test. Includes start in its directory `root`.
struct Tree(PathBuf);

impl Tree {
  fn new(name: &str, files: &[(&str, &str)]) -> Self {
    let tree = Self(env::temp_dir().join(format!("fraktor-config-files-{}-{name}", process::id())));
    fs::create_dir_all(tree.path("root")).expect("create the root");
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

  fn resolver(&self) -> FsIncludeResolver {
    FsIncludeResolver::new(self.path("root")).expect("the root is a directory")
  }

  /// Makes the link `link` to `target`, which is relative to the directory of the link.
  #[cfg(unix)]
  fn link(&self, link: &str, target: &str) {
    symlink(target, self.path(link)).expect("create a link");
  }
}

impl Drop for Tree {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.0).expect("remove the tree");
  }
}

fn include(resolver: &FsIncludeResolver, target: &str) -> Result<IncludeOutcome, IncludeError> {
  resolver.resolve(&request_for("main.conf", target, IncludeKind::File, false))
}

fn found(sources: &[(&str, SourceSyntax, &str)]) -> IncludeOutcome {
  let sources = sources.iter().map(|(origin, syntax, text)| ConfigSource::new(*origin, *syntax, *text));
  IncludeOutcome::Found(sources.collect())
}

fn refusal(outcome: Result<IncludeOutcome, IncludeError>) -> String {
  outcome.expect_err("the document must not be read").reason().to_owned()
}

/// Loads `root/main.conf` and every document that it includes.
fn load(tree: &Tree) -> Result<Config, ConfigError> {
  let text = fs::read_to_string(tree.path("root/main.conf")).expect("read the main document");
  let main = ConfigSource::new("main.conf", SourceSyntax::Conf, text);
  Config::parse_source(&main, &tree.resolver(), IncludeOptions::new())
}

/// `UtilTest.syntaxFromExtensionConf`
#[test]
fn the_extension_conf_names_a_hocon_document() {
  let tree = Tree::new("conf", &[("root/server.conf", "a = 1"), ("root/server.conf.json", "{}")]);
  assert_eq!(include(&tree.resolver(), "server.conf"), Ok(found(&[("server.conf", SourceSyntax::Conf, "a = 1")])));
}

/// `UtilTest.syntaxFromExtensionJson`
#[test]
fn the_extension_json_names_a_json_document() {
  let tree = Tree::new("json", &[("root/server.json", "{\"a\": 1}"), ("root/server.json.conf", "")]);
  assert_eq!(include(&tree.resolver(), "server.json"), Ok(found(&[("server.json", SourceSyntax::Json, "{\"a\": 1}")])));
}

/// `UtilTest.syntaxFromExtensionUnknown`
#[test]
fn another_extension_names_no_format_and_belongs_to_the_basename() {
  let tree = Tree::new("unknown", &[("root/server.yaml", "a: 1"), ("root/server.prod.conf", "a = 2")]);
  assert_eq!(include(&tree.resolver(), "server.yaml"), Ok(IncludeOutcome::Missing));
  assert_eq!(include(&tree.resolver(), "server.prod"), Ok(found(&[("server.prod.conf", SourceSyntax::Conf, "a = 2")])));
}

/// `UtilTest.syntaxFromExtensionNull`
#[test]
fn a_name_without_an_extension_names_no_format() {
  let tree = Tree::new("null", &[("root/server", "a = 1"), ("root/confconf", "a = 1")]);
  assert_eq!(include(&tree.resolver(), "server"), Ok(IncludeOutcome::Missing));
  assert_eq!(include(&tree.resolver(), "confconf"), Ok(IncludeOutcome::Missing));
}

#[test]
fn a_basename_stands_for_the_json_document_and_then_the_hocon_document() {
  let tree = Tree::new(
    "both",
    &[("root/db.conf", "a = 1"), ("root/db.json", "{}"), ("root/db.CONF.json", "{}"), ("root/db.CONF.conf", "a = 1")],
  );
  for name in ["db", "db.CONF"] {
    let json = format!("{name}.json");
    let conf = format!("{name}.conf");
    let both = found(&[(&json, SourceSyntax::Json, "{}"), (&conf, SourceSyntax::Conf, "a = 1")]);
    assert_eq!(include(&tree.resolver(), name), Ok(both), "{name}");
  }
}

#[test]
fn only_what_does_not_exist_is_missing() {
  let tree = Tree::new("errors", &[("root/plain.conf", ""), ("root/folder.conf/inner.conf", "")]);
  fs::write(tree.path("root/latin.conf"), [b'a', b'=', 0xE9]).expect("write a file");
  let resolver = tree.resolver();
  for target in ["nothing", "nowhere/nothing.conf", "plain.conf/nothing.conf"] {
    assert_eq!(include(&resolver, target), Ok(IncludeOutcome::Missing), "{target}");
  }
  for target in ["folder", "folder.conf", "latin.conf"] {
    let reason = refusal(include(&resolver, target));
    assert!(!reason.contains("outside of the root"), "{target}: {reason}");
  }
}

#[test]
fn a_path_out_of_the_root_needs_the_opt_in() {
  // The name of the other directory begins with the name of the root.
  let tree = Tree::new("outside", &[("root-other/db.conf", "a = 1"), ("root/sub/x.conf", "a = 2")]);
  let absolute = tree.path("root-other/db.conf").into_os_string().into_string().expect("a Unicode path");
  let resolver = tree.resolver();
  for target in ["../root-other/db", absolute.as_str()] {
    assert!(refusal(include(&resolver, target)).contains("outside of the root"), "{target}");
  }
  assert_eq!(include(&resolver, "sub/../../root/sub/x"), Ok(found(&[("sub/x.conf", SourceSyntax::Conf, "a = 2")])));
  let resolver = resolver.allow_outside_root();
  let outside = found(&[("../root-other/db.conf", SourceSyntax::Conf, "a = 1")]);
  assert_eq!(include(&resolver, "../root-other/db"), Ok(outside));
  let Ok(IncludeOutcome::Found(sources)) = include(&resolver, &absolute) else { panic!("the opt-in must read it") };
  assert_eq!(Path::new(sources[0].origin()), Path::new(&absolute));
}

#[cfg(unix)]
#[test]
fn a_link_out_of_the_root_needs_the_opt_in() {
  let tree = Tree::new("links", &[("other/db.conf", "a = 1"), ("root/sub/x.conf", "a = 2")]);
  tree.link("root/directory", "../other");
  tree.link("root/document.conf", "../other/db.conf");
  tree.link("root/inside", "sub");
  tree.link("root/dangling.conf", "../other/nothing.conf");
  let resolver = tree.resolver();
  for target in ["directory/db", "document.conf"] {
    assert!(refusal(include(&resolver, target)).contains("outside of the root"), "{target}");
  }
  assert_eq!(include(&resolver, "inside/x"), Ok(found(&[("sub/x.conf", SourceSyntax::Conf, "a = 2")])));
  assert_eq!(include(&resolver, "dangling"), Ok(IncludeOutcome::Missing));
  let resolver = resolver.allow_outside_root();
  assert_eq!(include(&resolver, "directory/db"), Ok(found(&[("directory/db.conf", SourceSyntax::Conf, "a = 1")])));
  assert_eq!(include(&resolver, "document"), Ok(found(&[("document.conf", SourceSyntax::Conf, "a = 1")])));
}

#[cfg(unix)]
#[test]
fn a_root_that_is_a_link_is_the_directory_behind_it() {
  let tree = Tree::new("root-link", &[("real/db.conf", "a = 1"), ("root/x.conf", "a = 2")]);
  tree.link("alias", "real");
  let resolver = FsIncludeResolver::new(tree.path("alias")).expect("the root is a directory");
  assert_eq!(include(&resolver, "db"), Ok(found(&[("db.conf", SourceSyntax::Conf, "a = 1")])));
  assert!(refusal(include(&resolver, "../root/x")).contains("outside of the root"));
}

#[test]
fn the_root_has_to_be_a_directory() {
  let tree = Tree::new("root", &[("root/db.conf", "")]);
  for root in ["nothing", "root/db.conf"] {
    let reason = FsIncludeResolver::new(tree.path(root)).expect_err("no directory").reason().to_owned();
    assert!(reason.contains(root), "{reason}");
  }
}

/// A name without `file()` is adjacent to its includer, and `file()` starts at the root.
#[test]
fn a_load_follows_the_files_from_directory_to_directory() {
  let files = [
    ("root/main.conf", "include \"sub/a\"\ninclude \"nothing\"\nlast = main"),
    ("root/sub/a.json", "{\"last\": \"json\", \"json\": 1}"),
    ("root/sub/a.conf", "include \"b\"\ninclude file(\"b\")\nlast = conf"),
    ("root/sub/b.conf", "beside = 1"),
    ("root/b.conf", "at-root = 1"),
  ];
  let tree = Tree::new("load", &files);
  let config = load(&tree).expect("every document can be read");
  assert_eq!(config.get_string("last"), Ok("main".to_owned()));
  for path in ["json", "beside", "at-root"] {
    assert_eq!(config.get_int(path), Ok(1), "{path}");
  }
}

/// The kernel tells documents apart by their names, so a detour in the path must not change the name.
#[test]
fn a_cycle_over_the_parent_directory_is_reported_as_one() {
  let files = [
    ("root/main.conf", "include \"sub/a.conf\""),
    ("root/sub/a.conf", "include \"./../b.conf\""),
    ("root/b.conf", "include \"sub/a.conf\""),
  ];
  let tree = Tree::new("cycle", &files);
  match load(&tree) {
    | Err(ConfigError::IncludeCycle { chain, .. }) => assert_eq!(chain, ["sub/a.conf", "b.conf", "sub/a.conf"]),
    | other => panic!("expected a cycle, got {other:?}"),
  }
}

/// A link to a document does not move the names that the document includes. The published jar reads the same one.
#[cfg(unix)]
#[test]
fn a_linked_document_includes_from_the_directory_of_the_link() {
  let files = [
    ("root/main.conf", "include \"link\""),
    ("root/sub/real.conf", "include \"b\""),
    ("root/sub/b.conf", "place = sub"),
    ("root/b.conf", "place = root"),
  ];
  let tree = Tree::new("adjacent", &files);
  tree.link("root/link.conf", "sub/real.conf");
  assert_eq!(load(&tree).and_then(|config| config.get_string("place")), Ok("root".to_owned()));
}

#[cfg(unix)]
#[test]
fn an_optional_include_that_leaves_the_root_fails_the_load() {
  let tree = Tree::new("refused", &[("root/main.conf", "include \"link\""), ("secret.conf", "password = 1")]);
  tree.link("root/link.conf", "../secret.conf");
  match load(&tree) {
    | Err(ConfigError::Include { reason, .. }) => assert!(reason.contains("outside of the root"), "{reason}"),
    | other => panic!("expected a refusal, got {other:?}"),
  }
}

const CHILD: &str = "FRAKTOR_CONFIG_ENV_TEST_CHILD";

/// Runs `body` in a child process that has `variables`, because a process cannot change its own environment safely.
fn with_environment(test: &str, variables: &[(impl AsRef<OsStr>, impl AsRef<OsStr>)], body: fn()) {
  if env::var_os(CHILD).is_some() {
    return body();
  }
  let mut child = Command::new(env::current_exe().expect("the path of this test"));
  child
    .args(["--exact", test, "--nocapture"])
    .env(CHILD, "1")
    .envs(variables.iter().map(|(name, value)| (name, value)));
  let output = child.output().expect("run the child process");
  let report = String::from_utf8_lossy(&output.stdout);
  assert!(output.status.success() && report.contains("1 passed"), "{report}");
}

#[test]
fn names_are_compared_with_case() {
  let variables = [("Fraktor_Case", "mixed"), ("FRAKTOR_EMPTY", "")];
  with_environment("names_are_compared_with_case", &variables, || {
    assert_eq!(StdEnvProvider.get("Fraktor_Case"), Ok(Some("mixed".to_owned())));
    assert_eq!(StdEnvProvider.get("FRAKTOR_CASE"), Ok(None));
    assert_eq!(StdEnvProvider.get("FRAKTOR_EMPTY"), Ok(Some(String::new())));
    assert_eq!(StdEnvProvider.names_with_prefix("Fraktor_"), Ok(vec!["Fraktor_Case".to_owned()]));
    assert_eq!(StdEnvProvider.names_with_prefix("FRAKTOR_CASE"), Ok(Vec::new()));
  });
}

#[test]
fn names_that_no_variable_can_have_are_not_set() {
  for name in ["", "PATH=", "PA\0TH"] {
    assert_eq!(StdEnvProvider.get(name), Ok(None), "{name:?}");
  }
}

#[test]
fn the_kernel_reads_the_environment_through_the_provider() {
  let variables = [("CONFIG_FORCE_db_user", "env"), ("FRAKTOR_HOST", "h1")];
  with_environment("the_kernel_reads_the_environment_through_the_provider", &variables, || {
    let forced = Config::from_env_overrides(&StdEnvProvider).expect("one variable");
    assert_eq!(forced.get_string("db.user"), Ok("env".to_owned()));
    let config = Config::parse_str("host = ${FRAKTOR_HOST}\nother = ${?Fraktor_Host}").expect("a document");
    let config = config.resolve_with_env(ResolveOptions::new(), &StdEnvProvider).expect("one is set, one is optional");
    assert_eq!(config.get_string("host"), Ok("h1".to_owned()));
    assert_eq!(config.has_path("other"), Ok(false));
  });
}

#[cfg(unix)]
#[test]
fn text_that_is_no_unicode_is_an_error_for_the_one_who_asks_for_it() {
  let not_unicode = OsStr::from_bytes(b"\xFF");
  let variables =
    [(OsStr::new("FRAKTOR_VALUE"), not_unicode), (OsStr::from_bytes(b"FRAKTOR_NAME_\xFF"), OsStr::new("x"))];
  with_environment("text_that_is_no_unicode_is_an_error_for_the_one_who_asks_for_it", &variables, || {
    let error = |name: &str| EnvError::NotUnicode { name: name.to_owned() };
    assert_eq!(StdEnvProvider.get("FRAKTOR_VALUE"), Err(error("FRAKTOR_VALUE")));
    assert_eq!(StdEnvProvider.names_with_prefix("FRAKTOR_V"), Ok(vec!["FRAKTOR_VALUE".to_owned()]));
    assert_eq!(StdEnvProvider.names_with_prefix("FRAKTOR_N"), Err(error("FRAKTOR_NAME_\u{FFFD}")));
    assert_eq!(StdEnvProvider.get("FRAKTOR_NAME"), Ok(None));
  });
}
