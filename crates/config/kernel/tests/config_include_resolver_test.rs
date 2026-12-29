// SPDX-License-Identifier: Apache-2.0

//! `include` statements that are followed through an in-memory `IncludeResolver` ("Includes" in `HOCON.md:919-1182` of
//! `config` v1.4.9, #1020).
//!
//! Tests name the upstream `ConfParserTest`, `ConfigTest`, or `PublicApiTest` cases that they cover. The documents are
//! our own. Values that `HOCON.md` leaves open were observed on the published `com.typesafe:config:1.4.9`.

use std::{cell::RefCell, collections::BTreeMap};

use fraktor_config_domain::include::{IncludePathPolicy, PathVerdict};
use fraktor_config_kernel::{include::IncludeOptions, Config, ConfigError};
use fraktor_config_port::{
  ConfigSource, IncludeError, IncludeKind, IncludeOutcome, IncludeRequest, IncludeResolver, SourceSyntax,
};

/// Documents by path. A name without an extension stands for `name.json` and then `name.conf`.
struct Documents {
  texts: BTreeMap<String, String>,
  requests: RefCell<Vec<IncludeRequest>>,
}

impl Documents {
  fn new(texts: &[(&str, &str)]) -> Self {
    let texts = texts.iter().map(|(path, text)| ((*path).to_owned(), (*text).to_owned())).collect();
    Self { texts, requests: RefCell::new(Vec::new()) }
  }

  fn load_with(&self, root: &str, options: IncludeOptions) -> Result<Config, ConfigError> {
    Config::parse_source(&ConfigSource::new("root.conf", SourceSyntax::Conf, root), self, options)
  }

  fn load(&self, root: &str) -> Result<Config, ConfigError> {
    self.load_with(root, IncludeOptions::default())
  }

  /// The JSON of the resolved load.
  fn json(&self, root: &str) -> String {
    let config = self.load(root).unwrap_or_else(|error| panic!("{root}: {error}"));
    config.resolve().unwrap_or_else(|error| panic!("{root}: {error}")).to_string()
  }

  fn requested(&self) -> Vec<String> {
    self.requests.borrow().iter().map(|request| request.target().to_owned()).collect()
  }
}

impl IncludeResolver for Documents {
  fn resolve(&self, request: &IncludeRequest) -> Result<IncludeOutcome, IncludeError> {
    self.requests.borrow_mut().push(request.clone());
    if request.target().contains("unreadable") {
      return Err(IncludeError::new("permission denied"));
    }
    let found: Vec<ConfigSource> = ["", ".json", ".conf"]
      .iter()
      .filter_map(|extension| {
        let path = format!("{}{extension}", request.target());
        let syntax = if path.ends_with(".json") { SourceSyntax::Json } else { SourceSyntax::Conf };
        self.texts.get(&path).map(|text| ConfigSource::new(path, syntax, text.as_str()))
      })
      .collect();
    Ok(if found.is_empty() { IncludeOutcome::Missing } else { IncludeOutcome::Found(found) })
  }
}

fn assert_parse_error(result: Result<Config, ConfigError>, line: usize, expected: &str) {
  match result {
    | Err(ConfigError::Parse { origin, reason }) => {
      assert_eq!(origin.line(), line, "{reason}");
      assert!(reason.contains(expected), "{reason}");
    },
    | other => panic!("expected '{expected}', got {other:?}"),
  }
}

fn assert_include_error(result: Result<Config, ConfigError>, place: (&str, usize), expected: &str) {
  match result {
    | Err(ConfigError::Include { origin, reason }) => {
      assert_eq!((origin.description(), origin.line()), place, "{reason}");
      assert!(reason.contains(expected), "{reason}");
    },
    | other => panic!("expected '{expected}', got {other:?}"),
  }
}

/// `includeFile`, `includeFileWithExtension`, `includeFileWhitespaceInsideParens`.
#[test]
fn file_form_reads_every_format_of_a_name_without_extension() {
  let documents = Documents::new(&[
    ("web.conf", "port = 80, limits { idle = 5s }"),
    ("web.json", r#"{"port": 8080, "scheme": "http"}"#),
  ]);
  let both = r#"{"limits":{"idle":"5s"},"port":80,"scheme":"http"}"#;
  assert_eq!(documents.json(r#"include file("web")"#), both);
  assert_eq!(documents.json("include file(  \n  \"web\"  \n  )"), both);
  assert_eq!(documents.json(r#"include file("web.conf")"#), r#"{"limits":{"idle":"5s"},"port":80}"#);
}

/// `includeFileNoWhitespaceOutsideParens`, `includeFileNotQuoted`, `includeFileNotQuotedAndSpecialChar`,
/// `includeFileUnclosedParens`.
#[test]
fn malformed_file_form_is_a_parse_error_before_anything_is_read() {
  let documents = Documents::new(&[("web.conf", "port = 80")]);
  assert_parse_error(documents.load("\ninclude file (\"web\")"), 2, "without a space before '('");
  assert_parse_error(documents.load("include file(web)"), 1, "expected a quoted string in file()");
  assert_parse_error(documents.load("include file(:web)"), 1, "expected a quoted string in file()");
  assert_parse_error(documents.load(r#"include file("web" and more"#), 1, "expected ')'");
  assert!(documents.requested().is_empty());
}

/// `includeRequiredMissing`, `includeRequiredFoundButNestedIncludeMissing`, `defaultParseOptions` (what is missing is
/// allowed to be so).
#[test]
fn only_a_required_include_fails_when_its_target_is_missing() {
  let documents = Documents::new(&[
    ("outer.conf", "include \"absent\"\nname = outer"),
    ("strict.conf", "name = strict\ninclude required(\"absent\")"),
  ]);
  assert_eq!(documents.json(r#"include "absent", include file("absent"), a = 1"#), r#"{"a":1}"#);
  assert_eq!(documents.json(r#"include required("outer")"#), r#"{"name":"outer"}"#);
  for statement in [r#"include required("absent")"#, r#"include required(file( "absent") )"#] {
    assert_include_error(documents.load(&format!("a = 1\n{statement}")), ("root.conf", 2), "'absent' was not found");
  }
  assert_include_error(documents.load(r#"include "strict""#), ("strict.conf", 2), "'absent' was not found");
}

#[test]
fn an_empty_list_of_documents_is_a_missing_target() {
  struct Nothing;
  impl IncludeResolver for Nothing {
    fn resolve(&self, _: &IncludeRequest) -> Result<IncludeOutcome, IncludeError> {
      Ok(IncludeOutcome::Found(Vec::new()))
    }
  }
  let load = |text: &str| {
    let root = ConfigSource::new("root.conf", SourceSyntax::Conf, text);
    Config::parse_source(&root, &Nothing, IncludeOptions::new())
  };
  assert_eq!(load(r#"include "a""#).map(|config| config.to_string()), Ok("{}".into()));
  assert_include_error(load(r#"include required("a")"#), ("root.conf", 1), "'a' was not found");
}

/// `includeRequiredFound`.
#[test]
fn required_include_of_an_existing_target_is_read() {
  let documents = Documents::new(&[("web.conf", "port = 80")]);
  for statement in [
    r#"required("web")"#,
    r#"required( "web" )"#,
    r#"required(file("web"))"#,
    r#"required( file("web"))"#,
    r#"required(file("web") )"#,
    r#"required( file( "web" ) )"#,
  ] {
    assert_eq!(documents.json(&format!("include {statement}")), r#"{"port":80}"#, "{statement}");
  }
}

/// `test03Includes`.
#[test]
fn included_fields_stand_in_the_place_of_the_statement() {
  let documents = Documents::new(&[
    ("web.conf", "port = 80, scheme = http, limits { idle = 5s, open = 9 }"),
    ("web.json", r#"{"from.json": [1, 2]}"#),
    ("db/main.conf", "host = db1, url = ${host}\":5432\""),
    ("scalar.conf", "o = 5"),
    ("reset.conf", "o = 5, o { q = 2 }"),
  ]);
  for (root, json) in [
    ("port = 1, include \"web.conf\"", r#"{"limits":{"idle":"5s","open":9},"port":80,"scheme":"http"}"#),
    ("include \"web.conf\", port = 1", r#"{"limits":{"idle":"5s","open":9},"port":1,"scheme":"http"}"#),
    (
      "a { limits { idle = 1s, extra = 1 }, include \"web\", limits.open = 0 }",
      r#"{"a":{"from.json":[1,2],"limits":{"extra":1,"idle":"5s","open":0},"port":80,"scheme":"http"}}"#,
    ),
    ("include \"db/main\"", r#"{"host":"db1","url":"db1:5432"}"#),
    ("include \"db/main\", host = db2", r#"{"host":"db2","url":"db2:5432"}"#),
    ("o { p = 1 }, include \"scalar\"", r#"{"o":5}"#),
    ("o { p = 1 }, include \"scalar\", o { r = 3 }", r#"{"o":{"r":3}}"#),
    ("o { p = 1 }, include \"reset\"", r#"{"o":{"q":2}}"#),
    ("b { p = 1 }, o = ${b}, include \"reset\"", r#"{"b":{"p":1},"o":{"q":2}}"#),
    ("a = { p = 1 } { include \"scalar\" }", r#"{"a":{"o":5,"p":1}}"#),
    ("include \"scalar\", x { include \"scalar\" }", r#"{"o":5,"x":{"o":5}}"#),
  ] {
    assert_eq!(documents.json(root), json, "{root}");
  }
}

/// `includersAreUsedRecursivelyWithString`, `fullIncluderUsed` for the two forms that are supported.
#[test]
fn the_resolver_is_asked_for_nested_includes_as_well() {
  let documents = Documents::new(&[
    ("site/all.conf", "include \"web\", include required(\"db/main\"), include file(\"plain\")"),
    ("site/web.conf", "port = 80"),
    ("site/db/main.conf", "include \"../web.conf\""),
  ]);
  documents.json("include \"site/all\"\ninclude file(\"absent\")");
  let basename = (SourceSyntax::Json, Some(SourceSyntax::Conf));
  let exact = (SourceSyntax::Conf, None);
  assert_eq!(
    documents.requests.take(),
    [
      IncludeRequest::new("root.conf", "site/all", IncludeKind::Heuristic, false, basename),
      IncludeRequest::new("site/all.conf", "site/web", IncludeKind::Heuristic, false, basename),
      IncludeRequest::new("site/all.conf", "site/db/main", IncludeKind::Heuristic, true, basename),
      IncludeRequest::new("site/db/main.conf", "site/db/../web.conf", IncludeKind::Heuristic, false, exact),
      IncludeRequest::new("site/all.conf", "plain", IncludeKind::File, false, basename),
      IncludeRequest::new("root.conf", "absent", IncludeKind::File, false, basename),
    ]
  );
}

/// `fullIncluderUsed` for the forms that are not supported.
#[test]
fn resources_that_are_no_paths_are_refused_without_a_request() {
  let documents = Documents::new(&[]);
  for (statement, reason) in [
    (r#"classpath("web")"#, "classpath() is not supported"),
    (r#"url("file:/web")"#, "url() is not supported"),
    (r#"required(url("https://example.com/web"))"#, "url() is not supported"),
    (r#""https://example.com/web""#, "the URL 'https://example.com/web' cannot be included"),
  ] {
    assert_include_error(documents.load(&format!("include {statement}")), ("root.conf", 1), reason);
  }
  assert_parse_error(documents.load(r#"include url("junk:junk")"#), 1, "invalid URL");
  assert!(documents.requested().is_empty());
}

/// `detectIncludeCycle`.
#[test]
fn a_document_that_includes_itself_is_a_cycle() {
  let documents = Documents::new(&[
    ("a.conf", "x = 1\nb { include \"b\" }"),
    ("b.conf", "include \"a.conf\""),
    ("self.conf", "include \"self\""),
    ("back.conf", "include \"root\""),
    ("root.conf", "include \"back\""),
  ]);
  for (root, place, chain) in [
    ("include \"a\"", ("b.conf", 1), ["a.conf", "b.conf", "a.conf"].as_slice()),
    ("include \"self\"", ("self.conf", 1), &["self.conf", "self.conf"]),
    ("include \"back\"", ("back.conf", 1), &["root.conf", "back.conf", "root.conf"]),
  ] {
    match documents.load(root) {
      | Err(ConfigError::IncludeCycle { origin, chain: found }) => {
        assert_eq!((origin.description(), origin.line()), place);
        assert_eq!(found, chain);
      },
      | other => panic!("{root}: {other:?}"),
    }
  }
}

/// `detectIncludeFromList`.
#[test]
fn a_document_inside_a_list_cannot_have_substitutions() {
  let documents = Documents::new(&[
    ("plain.conf", "p = [1, { q = 2 }]"),
    ("substitution.conf", "p = 1, q = ${p}"),
    ("nested.conf", "p = [{ q { r = a ${?x} } }]"),
    ("append.conf", "p += 1"),
  ]);
  let plain = r#"{"a":[{"p":[1,{"q":2}]}]}"#;
  assert_eq!(documents.json("a = [{ include \"plain\" }]"), plain);
  assert_eq!(documents.json("a += { include \"plain\" }"), plain);
  for name in ["substitution", "nested", "append"] {
    let expected = "included inside a list cannot have substitutions";
    assert_include_error(documents.load(&format!("a = [\n{{ include \"{name}\" }}]")), ("root.conf", 2), expected);
    assert_include_error(documents.load(&format!("a += {{ b {{ include \"{name}\" }} }}")), ("root.conf", 1), expected);
  }
}

#[test]
fn a_path_that_leaves_the_base_root_is_refused_unless_the_policy_allows_it() {
  let documents = Documents::new(&[
    ("sub/up.conf", "include \"../web\""),
    ("sub/far.conf", "include \"../../web\""),
    ("sub/file.conf", "include file(\"../web\")"),
    ("web.conf", "port = 80"),
    ("/etc/web.conf", "port = 81"),
    ("../web.conf", "port = 82"),
    ("sub/../web.conf", "port = 83"),
    ("sub/../../web.conf", "port = 84"),
  ]);
  let anywhere = IncludeOptions::new().with_path_policy(IncludePathPolicy::AllowOutsideRoot);
  assert_eq!(documents.json("include \"sub/up\""), r#"{"port":83}"#);
  documents.requests.take();
  for (root, origin, verdict, json) in [
    ("include \"/etc/web\"", "root.conf", PathVerdict::Absolute, r#"{"port":81}"#),
    ("include required(file(\"/etc/web\"))", "root.conf", PathVerdict::Absolute, r#"{"port":81}"#),
    ("include \"../web\"", "root.conf", PathVerdict::AboveRoot, r#"{"port":82}"#),
    ("include \"sub/far\"", "sub/far.conf", PathVerdict::AboveRoot, r#"{"port":84}"#),
    ("include \"sub/file\"", "sub/file.conf", PathVerdict::AboveRoot, r#"{"port":82}"#),
  ] {
    match documents.load(root) {
      | Err(ConfigError::IncludeDenied { origin: found, verdict: reason }) => {
        assert_eq!((found.description(), reason), (origin, verdict), "{root}");
      },
      | other => panic!("{root}: {other:?}"),
    }
    assert!(documents.requests.take().iter().all(|request| request.target().starts_with("sub/f")), "{root}");
    assert_eq!(documents.load_with(root, anywhere).map(|config| config.to_string()), Ok(json.into()), "{root}");
    documents.requests.take();
  }
  for root in ["include \"\"", "include \"a\\u0000b\""] {
    for options in [IncludeOptions::new(), anywhere] {
      let refused = documents.load_with(root, options);
      assert!(
        matches!(refused, Err(ConfigError::IncludeDenied { verdict: PathVerdict::Invalid, .. })),
        "{root}: {refused:?}"
      );
    }
  }
  assert!(documents.requested().is_empty());
}

#[test]
fn an_unreadable_target_fails_even_when_it_is_optional() {
  let result = Documents::new(&[]).load("include \"unreadable\"");
  assert_include_error(result, ("root.conf", 1), "'unreadable' cannot be read: permission denied");
}

fn assert_exceeded(result: Result<Config, ConfigError>, origin: &str, limit: u64) {
  match result {
    | Err(ConfigError::IncludeBudgetExceeded { origin: found, limit: reported }) => {
      assert_eq!((found.description(), reported), (origin, limit));
    },
    | other => panic!("{other:?}"),
  }
}

#[test]
fn included_documents_have_a_limit_on_depth_and_bytes() {
  let chain: Vec<(String, String)> =
    (1..=64).map(|n| (format!("d{n}.conf"), format!("k{n} = {n}, include \"d{}\"", n + 1))).collect();
  let load = |length: usize, options: IncludeOptions| {
    let texts: Vec<_> = chain[..length].iter().map(|(path, text)| (path.as_str(), text.as_str())).collect();
    Documents::new(&texts).load_with("include \"d1\"", options)
  };
  assert_eq!(IncludeOptions::default().max_depth(), 50);
  assert!(load(50, IncludeOptions::default()).is_ok());
  assert_exceeded(load(51, IncludeOptions::default()), "d50.conf", 50);
  assert_exceeded(load(1, IncludeOptions::new().with_max_depth(0)), "root.conf", 0);
  assert!(load(63, IncludeOptions::new().with_max_depth(u32::MAX)).is_ok());
  assert_exceeded(load(64, IncludeOptions::new().with_max_depth(u32::MAX)), "d63.conf", 63);

  let documents = Documents::new(&[("ten.conf", "a = 1234 #")]);
  let twice = "include \"ten\", include \"ten\"";
  assert_eq!(IncludeOptions::default().max_bytes(), 16 * 1024 * 1024);
  assert!(documents.load_with(twice, IncludeOptions::new().with_max_bytes(20)).is_ok());
  assert_exceeded(documents.load_with(twice, IncludeOptions::new().with_max_bytes(19)), "root.conf", 19);
}

/// Every document of the chain asks twice for the next one, so the number of reads doubles with each step.
#[test]
fn the_number_of_includes_is_bounded_when_the_text_is_short() {
  let texts: Vec<(String, String)> =
    (1..=40).map(|n| (format!("d{n}.conf"), format!("include \"d{0}\",include \"d{0}\"", n + 1))).collect();
  let texts: Vec<_> = texts.iter().map(|(path, text)| (path.as_str(), text.as_str())).collect();
  match Documents::new(&texts).load("include \"d1\"") {
    | Err(ConfigError::Parse { reason, .. }) => assert_eq!(reason, "document token limit exceeded"),
    | other => panic!("{other:?}"),
  }
}

#[test]
fn nesting_counts_across_documents() {
  let deep = format!("{}a = 1{}", "a {".repeat(100), "}".repeat(100));
  let documents = Documents::new(&[("deep.conf", &deep)]);
  assert!(documents.load("include \"deep\"").is_ok());
  let result = documents.load(&format!("{}include \"deep\"{}", "a {".repeat(100), "}".repeat(100)));
  assert_parse_error(result, 1, "nesting depth limit exceeded");
}

#[test]
fn errors_name_the_document_and_line_that_they_come_from() {
  let documents = Documents::new(&[("bad.conf", "a = 1\nb = ]"), ("list.conf", "[1]")]);
  match documents.load("include \"bad\"") {
    | Err(ConfigError::Parse { origin, .. }) => assert_eq!((origin.description(), origin.line()), ("bad.conf", 2)),
    | other => panic!("{other:?}"),
  }
  assert_parse_error(documents.load("a = 1\ninclude \"list\""), 1, "must be an object");
}

/// `HOCON.md:122-320` adds these forms to JSON. The published jar refuses them in a `.json` document. Those that it
/// accepts there are in the tests below.
#[test]
fn a_json_document_has_no_hocon_forms() {
  for (text, expected) in [
    (r#"{"a": 1, "b": [true, null, "x", {}], "c.d": -1.5e3}"#, None),
    ("{\"a\"\n:\n1\n,\n\"b\": 2}", None),
    ("", Some("must be an object or an array")),
    ("\"a\": 1", Some("must be an object or an array")),
    ("[1]", Some("must be an object")),
    ("{a: 1}", Some("text without quotes")),
    ("{1: 1}", Some("expected a quoted key")),
    ("{\"a\": 1} # note", Some("text without quotes")),
    ("{\n// note\n\"a\": 1}", Some("text without quotes")),
    ("{\"a\" = 1}", Some("expected ':'")),
    ("{\"a\" += 1}", Some("expected ':'")),
    ("{\"a\" {}}", Some("expected ':'")),
    ("{\"a\": b}", Some("text without quotes")),
    ("{\"a\": 1.2.3}", Some("invalid number")),
    ("{\"a\": ${b}}", Some("text without quotes")),
    ("{\"a\": 1 2}", Some("expected ','")),
    ("{\"a\": 1\n\"b\": 2}", Some("expected ','")),
    ("{\"a\": [1\n2]}", Some("expected ','")),
    ("{\"a\": 1,}", Some("no comma after the last item")),
    ("{\"a\": [1,]}", Some("no comma after the last item")),
    ("{\"a\": 1, \"a\": 2}", Some("same key twice")),
    ("{include \"x\"}", Some("text without quotes")),
  ] {
    let result = Documents::new(&[("a.json", text)]).load("include \"a\"");
    match (result, expected) {
      | (Ok(_), None) => {},
      | (Err(ConfigError::Parse { origin, reason }), Some(expected)) => {
        assert_eq!(origin.description(), "a.json", "{text}");
        assert!(reason.contains(expected), "{text}: {reason}");
      },
      | (result, _) => panic!("{text}: {result:?}"),
    }
  }
  let documents = Documents::new(&[("a.json", r#"{"c.d": 1}"#)]);
  assert_eq!(documents.json("include \"a\""), r#"{"c.d":1}"#);
}

/// What the document `text` gives in JSON syntax, or nothing when it is refused. As a root document and as an included
/// one it has to give the same.
fn read_json(text: &str) -> Option<String> {
  let documents = Documents::new(&[("a.json", text)]);
  let root = ConfigSource::new("root.json", SourceSyntax::Json, text);
  let results = [Config::parse_source(&root, &documents, IncludeOptions::default()), documents.load("include \"a\"")];
  let [alone, included] = results.map(|result| match result {
    | Ok(config) => Some(config.to_string()),
    | Err(ConfigError::Parse { .. }) => None,
    | Err(other) => panic!("{text}: {other:?}"),
  });
  assert_eq!(alone, included, "{text}");
  alone
}

fn assert_json_rows(rows: &[(&str, Option<&str>)]) {
  for (text, expected) in rows {
    assert_eq!(read_json(text).as_deref(), *expected, "{text}");
  }
}

/// The published `com.typesafe:config:1.4.9` reads triple quotes with `ConfigSyntax.JSON` as well, though JSON has none
/// (#3637). Every row was observed on it with `ConfigRenderOptions.concise`.
#[test]
fn a_json_document_can_have_triple_quotes_as_in_config_1_4_9() {
  assert_json_rows(&[
    (r#"{"a": """hello"""}"#, Some(r#"{"a":"hello"}"#)),
    (r#"{"""a""": 1}"#, Some(r#"{"a":1}"#)),
    (r#"{"""a.b""": 1}"#, Some(r#"{"a.b":1}"#)),
    (r#"{"a": """x""""}"#, Some(r#"{"a":"x\""}"#)),
    ("{\"a\": \"\"\"one\ntwo\"\"\"}", Some(r#"{"a":"one\ntwo"}"#)),
    (r#"{"a": """x}"#, None),
    (r#"{"a": """b""" "c"}"#, None),
  ]);
}

/// The published `com.typesafe:config:1.4.9` reads the same numbers with `ConfigSyntax.JSON` as in HOCON, and more than
/// RFC 8259 has (#3640). Every row was observed on it with `ConfigRenderOptions.concise`.
#[test]
fn a_json_document_has_the_numbers_of_config_1_4_9() {
  assert_json_rows(&[
    (r#"{"a": 007}"#, Some(r#"{"a":7}"#)),
    (r#"{"a": -01}"#, Some(r#"{"a":-1}"#)),
    (r#"{"a": 00}"#, Some(r#"{"a":0}"#)),
    (r#"{"a": 1.}"#, Some(r#"{"a":1}"#)),
    (r#"{"a": -1.}"#, Some(r#"{"a":-1}"#)),
    (r#"{"a": -.5}"#, Some(r#"{"a":-0.5}"#)),
    (r#"{"a": 01.5}"#, Some(r#"{"a":1.5}"#)),
    (r#"{"a": 1.e5}"#, Some(r#"{"a":100000}"#)),
    (r#"{"a": .5}"#, None),
    (r#"{"a": +1}"#, None),
    (r#"{"a": 1e}"#, None),
    (r#"{"a": -}"#, None),
    (r#"{"a": 0x1}"#, None),
  ]);
}

/// `JsonTest.validJsonWorks` puts U+2003 between the tokens of its JSON documents. The other rows were observed on
/// `com.typesafe:config:1.4.9`.
#[test]
fn a_json_document_can_have_the_whitespace_of_hocon() {
  for space in ['\u{2003}', '\u{a0}', '\u{feff}', '\u{b}'] {
    let text = format!("{{\"a\":{space}1{space},{space}\"b\"{space}:{space}2}}");
    assert_eq!(read_json(&text).as_deref(), Some(r#"{"a":1,"b":2}"#), "{space:?}");
  }
}
