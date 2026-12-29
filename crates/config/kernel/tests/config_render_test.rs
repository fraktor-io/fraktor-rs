// SPDX-License-Identifier: Apache-2.0

//! Rendering as JSON or HOCON, and the origins that comments name (#1024).

use fraktor_config_kernel::{
  render::RenderOptions,
  resolve::ResolveOptions,
  value::{ConfigObject, ConfigPath, ConfigValue, NonNanF64, Origin},
  Config,
};

/// Texts with a character or a word that means something in HOCON, separated by `|`.
const TEXTS: &str =
  "| |plain|two words| edges |a.b|a//b|a/b|#c|x#c|include|includes|true|nullable|off|12|-dash|1e5|v1|\
  say \"hi\"|back\\slash|\"\"\"|tab\tnewline\ncr\r|\u{8}\u{c}\u{1}\u{1f}\u{7f}|\u{a0}nbsp|\u{feff}|日本語|𠜎😀|\
  ${x}|a+=b|{}|[1]|a,b|<env variable>";

fn hocon() -> RenderOptions {
  RenderOptions::concise().with_json(false)
}

fn option_combinations() -> impl Iterator<Item = RenderOptions> {
  (0..8u8).map(|bits| {
    RenderOptions::default().with_formatted(bits & 1 == 0).with_origin_comments(bits & 2 == 0).with_json(bits & 4 == 0)
  })
}

fn parsed(name: &str, text: &str) -> Config {
  Config::parse_str_with_origin(text, &Origin::new(name, 0)).unwrap_or_else(|err| panic!("{text}: {err:?}"))
}

fn string(text: &str) -> ConfigValue {
  ConfigValue::String(text.to_string(), Origin::new("test", 0))
}

fn object(origin: Origin, fields: &[(&str, ConfigValue)]) -> ConfigObject {
  ConfigObject::new(fields.iter().map(|(key, value)| (key.to_string(), value.clone())).collect(), origin)
}

// Upstream case: ConfigTest.scala::renderRoundTrip@v1.4.9 (own documents)
#[test]
fn a_rendered_config_parses_back_to_an_equal_one() {
  let documents = [
    "{}",
    "a = {}, b = [], c = [[], {}], d.e.f = null",
    "n = [1, -0, 007, 1.50, 1e3, 1e400, -1e400, 5e-324, 9223372036854775808, 123456789012345678901234567890]",
    "s = hello, t = [true, off, yes], \"a.b\" = 1, a.b = 2, \"\" = 3, \"include\" = 4, \"x y\" = 5",
    "base { x = 1, y = ${?missing} }\nnext = ${base} { x = 2 }\nnext.z = [${base.x}, 3] [4]",
    "p = 1.50, t = ${p}\" \"${p}, u = ${p} 007 true null \"q\", v = \"a\"${?missing}\"b\", w = 1${p}2",
    "o = ${?none}, o = { k = 1 }, o = ${?none} { l = 2 }, list = [1], list += 2, list += { m = ${p} }, p = x",
  ];
  for document in documents {
    let config = parsed("doc", document);
    let resolved = config.resolve().expect("resolve");
    for options in option_combinations() {
      let (text, resolved_text) = (config.render(options), resolved.render(options));
      let (again, resolved_again) = (parsed("again", &text), parsed("again", &resolved_text));
      assert_eq!(again, config, "{options:?}\n{text}");
      assert_eq!(resolved_again, resolved, "{options:?}\n{resolved_text}");
      assert_eq!(again.resolve().expect("resolve"), resolved, "{options:?}\n{text}");
      if !resolved_text.contains('#') {
        assert_eq!(resolved_again.render(options), resolved_text);
      }
    }
  }
}

// Upstream case: UtilTest.scala::renderJsonString@v1.4.9 (own strings)
// Upstream case: UtilTest.scala::renderUnquotedIfPossible@v1.4.9 (own strings)
#[test]
fn every_string_reads_back_as_a_value_a_key_and_a_path_segment() {
  for text in TEXTS.split('|') {
    let list = ConfigValue::List(vec![string(text), string("next")], Origin::new("test", 0));
    let root = Config::from_object(object(Origin::new("test", 0), &[(text, string(text)), ("list", list)]));
    for options in option_combinations() {
      let rendered = root.render(options);
      assert_eq!(parsed("again", &rendered), root, "{options:?}\n{rendered}");
    }
    let path = ConfigPath::from_segments(vec![text.to_string(), "x".to_string()]).expect("path");
    assert_eq!(ConfigPath::parse(&path.render()), Ok(path));
  }
  let quoted = |text: &str| string(text).render(hocon()).starts_with('"');
  let unquoted: Vec<&str> = TEXTS.split('|').filter(|text| !quoted(text)).collect();
  assert_eq!(unquoted, ["plain", "a.b", "a/b", "include", "includes", "off", "v1", "日本語", "𠜎😀"]);
  assert_eq!(string("a\u{1}\"\\\n").render(RenderOptions::concise()), r#""a\u0001\"\\\n""#);
}

#[test]
fn doubles_render_with_readable_numeric_spellings() {
  for (number, expected) in [
    (f64::INFINITY, "1e999"),
    (f64::NEG_INFINITY, "-1e999"),
    (9_223_372_036_854_775_808.0, "9223372036854775808"),
    (-9_223_372_036_854_775_808.0, "-9223372036854775808"),
    (1.25, "1.25"),
  ] {
    let value = ConfigValue::Double(NonNanF64::new(number).expect("a number"), Origin::new("test", 0));
    assert_eq!(value.render(RenderOptions::concise()), expected);
    assert_eq!(value.render(hocon()), expected);
  }
}

#[test]
fn numbers_read_back_as_equal_numbers() {
  let two_to_63 = 9_223_372_036_854_775_808.0;
  let numbers =
    [0.0, -0.0, 0.1, 1e21, -two_to_63, two_to_63, f64::MAX, f64::MIN_POSITIVE, f64::INFINITY, -f64::INFINITY];
  for number in numbers {
    let value = ConfigValue::Double(NonNanF64::new(number).expect("a number"), Origin::new("test", 0));
    let config = Config::from_object(object(Origin::new("test", 0), &[("n", value)]));
    assert_eq!(parsed("again", &config.render(RenderOptions::concise())), config);
  }
  let big = parsed("doc", "n = 9223372036854775808, s = \"9223372036854775808\"");
  assert_eq!(big.render(RenderOptions::concise()), r#"{"n":9223372036854775808,"s":"9223372036854775808"}"#);
}

// Upstream case: ConcatenationTest.scala::renderArrayConcatenationRoundTrip@v1.4.9
#[test]
fn a_rendered_list_concatenation_still_resolves() {
  let config = parsed("doc", "part = [3, 4]\nall = ${part} ${part}\nsum = ${part}[5]");
  let text = config.render(RenderOptions::default().with_json(false).with_origin_comments(false));
  assert!(
    text.contains("\n    all=${part} ${part}\n") && text.contains("\n    sum=${part}[\n        5\n    ]\n"),
    "{text}"
  );
  let resolved = parsed("again", &text).resolve().expect("resolve");
  assert_eq!(resolved.render(hocon()), "{all=[3,4,3,4],part=[3,4],sum=[3,4,5]}");
}

// Two scalars without a gap are one string, and a gap that nothing stands before is text.
#[test]
fn a_partly_resolved_concatenation_keeps_its_text() {
  let config = parsed("doc", "a = \"x\", b = ${a}\"\"${?a}1${late}, c = ${?no} y ${late}, d = [${late} ${a}]");
  let options = ResolveOptions::new().with_allow_unresolved(true);
  let partial = config.resolve_with(options).expect("partial");
  let late = parsed("late", "late = L");
  let expected = config.with_fallback(&late).resolve().expect("resolve");
  for options in option_combinations() {
    let text = partial.render(options);
    let resolved = parsed("again", &text).with_fallback(&late).resolve().expect("resolve");
    assert_eq!(resolved, expected, "{options:?}\n{text}");
  }
}

/// Renders what a partial resolve of `document` leaves, and checks that the text still resolves to what `document` does
/// once `late` is there. Returns the concise HOCON text.
fn partial_text(document: &str, late: &str) -> String {
  let (config, late) = (parsed("doc", document), parsed("late", late));
  let partial = config.resolve_with(ResolveOptions::new().with_allow_unresolved(true)).expect("partial");
  let expected = config.with_fallback(&late).resolve().expect("resolve");
  assert_eq!(partial.with_fallback(&late).resolve().expect("resolve"), expected, "{document}: without a text");
  for options in option_combinations() {
    let text = partial.render(options);
    let again = Config::parse_str(&text).unwrap_or_else(|error| panic!("{document}: {error}\n{options:?}\n{text}"));
    let resolved = again.with_fallback(&late).resolve().unwrap_or_else(|error| panic!("{document}: {error}\n{text}"));
    assert_eq!(resolved, expected, "{document}: {options:?}\n{text}");
  }
  partial.render(hocon())
}

/// A copied merge stack has the key once for each layer, as the field has that it was copied from (#3593).
#[test]
fn a_copied_merge_stack_repeats_its_key() {
  let stack = "c = ${late}, c = {x = 1}";
  for (fields, expected) in [
    ("a = ${c}", "a=${late},a={x=1}"),
    ("a = {k = ${c}}", "a={k=${late},k={x=1}}"),
    ("a = ${b}, b = ${c}", "a=${late},a={x=1},b=${late},b={x=1}"),
    ("a = ${c}, a.y = 1", "a=${late},a={x=1},a={y=1}"),
    ("a = [${c}]", "a=[]{0=${late},0={x=1}}"),
    ("a = [1, ${c}, 2, ${c}]", "a=[1]{0=${late},0={x=1}}[2]{0=${late},0={x=1}}"),
    ("a = [{k = ${c}}]", "a=[{k=${late},k={x=1}}]"),
    ("a = [[${c}]]", "a=[[]{0=${late},0={x=1}}]"),
  ] {
    let text = partial_text(&format!("{fields}, {stack}"), "late = {z = 3}");
    assert_eq!(text, format!("{{{expected},c=${{late}},c={{x=1}}}}"));
  }
}

/// An append in a copied stack has the element once (`HOCON.md:719-736`, #3593).
#[test]
fn a_copied_append_reads_back_once() {
  let stack = "c.x = ${late}, c.x += 2";
  for (fields, expected) in [
    ("a = ${c}", "a={x=${late},x=${late}[2]}"),
    ("a = ${c.x}", "a=${late},a=${late}[2]"),
    ("a = [${c.x}]", "a=[]{0=${late},0=${late}[2]}"),
    ("a = ${c.x} [3]", "a=${c.x}[3]"),
  ] {
    let text = partial_text(&format!("{fields}, {stack}"), "late = [1]");
    assert_eq!(text, format!("{{{expected},c={{x=${{late}},x=${{late}}[2]}}}}"));
  }
}

/// No key can stand for each layer between the parts of a concatenation, and above another value a layer that is no
/// object would hide it (`HOCON.md:197-205`). An append to a stack of several layers refers to them, which only its own
/// field can do (`HOCON.md:738-746`). A reference to the field stands for such a copy (#3593).
#[test]
fn a_copy_whose_text_would_change_its_meaning_is_a_reference() {
  for (document, late, expected) in [
    ("a = ${c} {y = 2}, c = ${late}, c = {x = 1}", "late = {z = 3}", "a=${c}{y=2},c=${late},c={x=1}"),
    ("a = [${c} {y = 2}], c = ${late}, c = {x = 1}", "late = {z = 3}", "a=[${c}{y=2}],c=${late},c={x=1}"),
    // A stack that may turn out to be no value keeps the reference optional.
    (
      "a = ${?c} {y = 2}, c = ${?d.p}, c = ${?d.q}, d = ${late}",
      "late = {z = 3}",
      "a=${?c}{y=2},c=${?d.p},c=${?d.q},d=${late}",
    ),
    ("a = {q = 1}, a = ${c}, c = 5, c = ${late}", "late = {z = 3}", "a={q=1},a=${c},c=5,c=${late}"),
    ("a = {x = [2]}, a = {x = ${late}}, a = ${?a.x}", "late = {z = 3}", "a={x=[2],x=${late}},a=${?a.x}"),
    (
      "b.x = ${late}, b.x = ${late}, b.x += 1, z = ${b.x}",
      "late = [3]",
      "b={x=${late},x=${late},x=${?b.x}[1]},z=${b.x}",
    ),
  ] {
    assert_eq!(partial_text(document, late), format!("{{{expected}}}"));
  }
}

/// A copy is written with the reference that the document has. Whether its value may be missing does not matter: a
/// required reference to a missing value has to fail in the text as well (#3649).
#[test]
fn a_copied_merge_layer_is_read_as_the_document_reads_it() {
  for (gap, reference) in [("", "${?c}"), (" ", "${?c}"), (" ", "${c}")] {
    let document = format!(r#"a = {reference}"!", c = ${{?d.p}}{gap}${{?d.q}}, c = ${{?d.r}}, d = ${{late}}"#);
    let text = partial_text(&document, "late = {}");
    assert!(text.starts_with(&format!("{{a={reference}")), "{document}: {text}");
  }
}

/// An entry of a copied object has no reference of its own, so its value decides. Whitespace between missing
/// substitutions still supplies a string (HOCON.md:331-333,630-642).
#[test]
fn a_gap_in_an_entry_of_a_copied_object_keeps_the_reference_required() {
  for (gap, reference) in [("", "${?o.c}"), (" ", "${o.c}")] {
    let document = format!(r#"a = ${{o}}, o = {{c = ${{?d.p}}, c = ${{?o.c.k}}{gap}${{?d.q}}}}, d = ${{late}}"#);
    let text = partial_text(&document, "late = {}");
    assert!(text.starts_with(&format!("{{a={{c={reference}}}")), "{document}: {text}");
  }
}

/// The text of a copy hides the values of environment variables as every other text does.
#[test]
fn a_copy_hides_values_from_the_environment() {
  let secret = ConfigValue::String("secret".to_string(), Origin::env_variables());
  let environment = Config::from_object(object(Origin::env_variables(), &[("home", secret)]));
  let config = parsed("doc", "a = ${c}, c = ${home}\" \"${late}").with_fallback(&environment);
  let partial = config.resolve_with(ResolveOptions::new().with_allow_unresolved(true)).expect("partial");
  let text = partial.render(hocon().with_show_env_variable_values(false));
  assert!(!text.contains("secret"), "{text}");
}

// Upstream case: ConfigValueTest.scala::renderSorting@v1.4.9
#[test]
fn number_keys_come_first_in_numeric_order() {
  let config = parsed("doc", "b=1,10=2,9=3,9a=4,010=5,a=6,100000000000000000000000=7,-1=8,0=9");
  let expected = r#"{"0":9,"9":3,"010":5,"10":2,"100000000000000000000000":7,"-1":8,"9a":4,"a":6,"b":1}"#;
  assert_eq!((config.render(RenderOptions::concise()).as_str(), config.to_string().as_str()), (expected, expected));
}

#[test]
fn numeric_ties_keep_map_order_and_empty_keys_sort_as_text() {
  let config = parsed("doc", r#"""=1, "00"=2, "0"=3, "008"=4, "8"=5, "00x"=6, "９"=7"#);
  let expected = r#"{"0":3,"00":2,"008":4,"8":5,"":1,"00x":6,"９":7}"#;
  assert_eq!(config.render(RenderOptions::concise()), expected);
  assert_eq!(config.to_string(), expected);
}

// Upstream case: ConfigValueTest.scala::renderList@v1.4.9
#[test]
fn formatted_text_is_indented_per_container() {
  let config = parsed("doc", "servers = [{ port = 1, tags = [] }, { host = \"h 2\" }]");
  let list = config.get_value("servers").expect("list");
  let plain = RenderOptions::default().with_origin_comments(false);
  assert_eq!(
    list.render(plain.with_json(false)),
    "[\n    {\n        port=1\n        tags=[]\n    },\n    {\n        host=\"h 2\"\n    }\n]"
  );
  let nested = parsed("doc", "a { b = 1, c = x }");
  let (hocon_text, json_text) = (nested.render(plain.with_json(false)), nested.render(plain));
  assert_eq!(hocon_text, "{\n    a {\n        b=1\n        c=x\n    }\n}");
  assert_eq!(json_text, "{\n    \"a\" : {\n        \"b\" : 1,\n        \"c\" : \"x\"\n    }\n}");
}

// Upstream case: ConfigValueTest.scala::renderWithNewlinesInDescription@v1.4.9
#[test]
fn a_description_of_several_lines_stays_a_comment() {
  let item = ConfigValue::Int(7, Origin::new("first\nx = 1", 0));
  let list = ConfigValue::List(vec![item], Origin::new("\n}\n", 0));
  let config = Config::from_object(object(Origin::new("root", 0), &[("k", list)]));
  let text = config.render(RenderOptions::default().with_json(false));
  assert_eq!(text, "{\n    #\n    # }\n    #\n    k=[\n        # first\n        # x = 1\n        7\n    ]\n}");
  assert_eq!(parsed("again", &text), config);
}

// Upstream case: ConfigTest.scala::renderShowEnvVariableValues@v1.4.9 (origins set by hand: no crate reads the
// environment yet)
#[test]
fn values_from_the_environment_can_be_hidden() {
  let env = |text: &str| ConfigValue::String(text.to_string(), Origin::env_variables());
  let keys = ConfigValue::List(vec![env("B"), string("open")], Origin::new("doc", 2));
  let config = Config::from_object(object(Origin::new("doc", 1), &[("keys", keys), ("secret", env("A"))]));
  let hidden = RenderOptions::default().with_show_env_variable_values(false);
  assert_eq!(
    config.render(hidden),
    "{\n    # doc: 2\n    \"keys\" : [\n        # env variables\n        \"<env variable>\",\n        # test\n        \
     \"open\"\n    ],\n    # env variables\n    \"secret\" : \"<env variable>\"\n}"
  );
  let short = config.render(hocon().with_show_env_variable_values(false));
  assert_eq!(short, "{keys=[\"<env variable>\",open],secret=\"<env variable>\"}");
  assert_eq!(config.render(RenderOptions::concise()), r#"{"keys":["B","open"],"secret":"A"}"#);
}

// Upstream case: ConfigTest.scala::test01Origins@v1.4.9 (origin given to the parser: no crate loads resources yet)
#[test]
fn a_value_names_the_resource_and_the_line_that_it_comes_from() {
  let resource = Origin::from_resource("app.conf", Some("file:/srv/app.conf"));
  let config = Config::parse_str_with_origin("ints {\n\n  two = 2\n}", &resource).expect("parse");
  let origin = config.get_value("ints.two").expect("value").origin().clone();
  assert_eq!(origin.to_string(), "app.conf @ file:/srv/app.conf: 3");
  assert_eq!((origin.resource(), origin.url()), (Some("app.conf"), Some("file:/srv/app.conf")));
  assert_eq!((origin.filename(), origin.line()), (Some("/srv/app.conf"), 3));
  assert_eq!(Origin::from_resource("app.properties", None).to_string(), "app.properties");
}

// Upstream case: ConfigValueTest.scala::configOriginFileAndLine@v1.4.9
#[test]
fn only_a_file_origin_has_a_filename() {
  let (file, named) = (Origin::from_file("conf/a"), Origin::new("b", 0));
  assert_eq!((file.filename(), file.with_line(3).filename()), (Some("conf/a"), Some("conf/a")));
  assert_eq!((named.filename(), named.with_line(4).filename(), named.url(), file.url()), (None, None, None, None));
  assert_eq!((file.to_string().as_str(), named.to_string().as_str()), ("conf/a", "b"));
  assert_eq!((file.with_line(3).to_string().as_str(), named.with_line(4).to_string().as_str()), ("conf/a: 3", "b: 4"));
  for (url, filename) in [
    ("", None),
    ("file", None),
    ("FILE:/x", None),
    ("https://h/x", None),
    ("file:", Some("")),
    ("file:relative", Some("relative")),
    ("file:/x", Some("/x")),
    ("file://", None),
    ("file://host", None),
    ("file://host/", Some("/")),
    ("file:///x/y", Some("/x/y")),
    ("file://例/設定/a", Some("/設定/a")),
    ("file:////a", Some("//a")),
  ] {
    let origin = Origin::from_url(url);
    assert_eq!((origin.filename(), origin.url(), origin.description()), (filename, Some(url), url));
    assert_eq!(Origin::from_resource("app.conf", Some(url)).filename(), filename, "{url:?}");
  }
}

// Upstream case: ConfigValueTest.scala::mergeOriginsWorks@v1.4.9
#[test]
fn a_merge_names_each_source_once() {
  let full = |name: &str| object(Origin::new(name, 0), &[("k", ConfigValue::Int(1, Origin::new(name, 0)))]);
  let empty = |name: &str| object(Origin::new(name, 0), &[]);
  let (ab, xy) = (full("a").with_fallback(&full("b")), full("x").with_fallback(&full("y")));
  let cases = [
    (ab.clone(), "merge of a,b"),
    (full("a").with_fallback(&xy), "merge of a,x,y"),
    (ab.with_fallback(&xy), "merge of a,b,x,y"),
    (ab.with_fallback(&full("b")), "merge of a,b"),
    (full("a").with_fallback(&full("a")), "a"),
    (empty("e").with_fallback(&full("a")), "a"),
    (full("a").with_fallback(&empty("e")), "a"),
    (empty("e").with_fallback(&empty("f")), "e"),
  ];
  for (object, description) in cases {
    assert_eq!(object.origin().description(), description);
  }
  let many = (0..100).fold(full("first"), |winner, index| winner.with_fallback(&full(&format!("n{index}"))));
  assert_eq!(many.origin().description().split(',').count(), 32);
}
