// SPDX-License-Identifier: Apache-2.0
//! A Scala original is counted only when every case is read (#1846, #141, #153).

use std::collections::BTreeSet;

use ledger_scala_cases_domain::StepsPerCharacter;

/// One case with its heading written out, as the Python scanner gave it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ScalaCase {
  heading: Option<String>,
  name:    String,
}

/// What the reader read, with each case's heading written out.
#[derive(Clone, Debug, PartialEq, Eq)]
enum ScalaCases {
  Read(BTreeSet<ScalaCase>),
  Unreadable(String),
}

fn read_scala_cases(text: &str, require_heading: bool, bound: StepsPerCharacter) -> ScalaCases {
  match ledger_scala_cases_domain::read_scala_cases(text, require_heading, bound) {
    | ledger_scala_cases_domain::ScalaCases::Unreadable(reason) => ScalaCases::Unreadable(reason),
    | ledger_scala_cases_domain::ScalaCases::Read(read) => ScalaCases::Read(
      read
        .cases
        .into_iter()
        .map(|(heading, name)| ScalaCase { heading: heading.map(|i| read.headings[i].clone()), name })
        .collect(),
    ),
  }
}

// Lines 23-30 of Pekko v2.0.0 stream-tests/.../impl/fusing/GraphInterpreterPortsSpec.scala, cut
// short.
const PORTS_SPEC: &str = r#"class GraphInterpreterPortsSpec extends StreamSpec with GraphInterpreterSpecKit {
  "Port states" must {
    for (chasing <- List(false, true)) {
      s"properly transition on push and pull (chasing = $chasing)" in new PortTestSetup(chasing) {
        lastEvents() should be(Set.empty)
        out.isAvailable should be(false)
      }
    }
  }
}
"#;

fn spec(body: &str) -> String {
  format!("class S extends PekkoSpec {{\n  \"A\" must {{\n{body}  }}\n}}\n")
}

fn read(text: &str) -> ScalaCases {
  read_scala_cases(text, false, StepsPerCharacter::LEDGER)
}

fn read_headed(text: &str) -> ScalaCases {
  read_scala_cases(text, true, StepsPerCharacter::LEDGER)
}

fn cases(expected: &[(Option<&str>, &str)]) -> ScalaCases {
  ScalaCases::Read(
    expected
      .iter()
      .map(|(heading, name)| ScalaCase { heading: heading.map(str::to_owned), name: (*name).to_owned() })
      .collect(),
  )
}

fn unreadable_reason(read: ScalaCases) -> String {
  match read {
    | ScalaCases::Unreadable(reason) => reason,
    | ScalaCases::Read(cases) => panic!("expected an unreadable file, read {cases:?}"),
  }
}

#[test]
fn the_ports_spec_is_unreadable_not_zero_cases() {
  let reason = unreadable_reason(read(PORTS_SPEC));
  assert!(reason.starts_with("line 4:") && reason.contains("PortTestSetup"), "{reason}");
}

#[test]
fn each_construct_the_parser_does_not_count_is_unreadable() {
  let interpolated_expression =
    spec("    \"x\" in { val s = s\"\"\"${\n      \"\"\"ignored\n      \"fake\" in {}\n      ignored\"\"\"\n    }\"\"\"; () }\n    \"y\" in {}\n");
  let dollar_interpolator =
    spec("    \"x\" in { val s = s$\"\"\"${\n      \"\"\"ignored\n      \"fake\" in {}\n      ignored\"\"\"\n    }\"\"\"; () }\n    \"y\" in {}\n");
  let table: Vec<(&str, String, &str)> = vec![
    ("an interpolated name", spec("    s\"case $x\" in {}\n"), "line 3:"),
    ("a loop of cases", spec("    for (i <- 1 to 2) s\"h $i\" in {}\n"), "line 3:"),
    ("a helper that declares cases", spec("    \"x\" in {}\n    def check(n: String) = n in {}\n"), "line 4:"),
    ("a when heading", "class S {\n  \"A\" when {\n    \"x\" in {}\n  }\n}\n".into(), "line 2:"),
    ("a can heading", "class S {\n  \"A\" can {\n    \"x\" in {}\n  }\n}\n".into(), "line 2:"),
    ("a helper that declares a should heading", spec("    \"x\" in {}\n    def check(n: String) = n should {}\n"), "line 4:"),
    ("a variable heading with another declaration", "class S {\n  name should { \"x\" in pending }\n}\n".into(), "line 2:"),
    ("a variable should heading with its brace on the next line", "class S {\n  name should\n  {\n    \"x\" in {}\n  }\n}\n".into(), "line 3:"),
    ("an identifier-led concatenated heading over two lines", "class S {\n  prefix +\n    name should {\n      \"x\" in {}\n    }\n}\n".into(), "line 3:"),
    ("an identifier-led must heading continued by a string", "class S {\n  prefix +\n    \" suffix\" must {\n      \"x\" in {}\n    }\n}\n".into(), "line 3:"),
    ("a concatenated heading over three lines", "class S {\n  prefix +\n    middle +\n    name should {\n      \"x\" in {}\n    }\n}\n".into(), "line 4:"),
    ("a ++ concatenated heading over two lines", "class S {\n  \"prefix\" ++\n    \"suffix\" must {\n      \"x\" in {}\n    }\n}\n".into(), "line 3:"),
    ("a + continuation after a val binding", "class S {\n  val result = \"prefix\" +\n    name must {\n      \"x\" in {}\n    }\n}\n".into(), "line 3:"),
    ("in new Setup", spec("    \"x\" in new Setup {\n    }\n"), "line 3:"),
    ("in pending", spec("    \"x\" in pending\n"), "line 3:"),
    ("a triple-quoted case name", spec("    \"\"\"x\"\"\" in {}\n"), "line 3:"),
    ("a triple-quoted case name with a comment before in", spec("    \"\"\"x\"\"\" /* note */ in {}\n"), "line 3:"),
    ("a triple-quoted string that is not closed", spec("    val c = \"\"\"x\n"), "line 3:"),
    ("a triple-quoted string inside an interpolated expression", interpolated_expression, "line 3:"),
    ("a triple-quoted string inside an expression of an interpolator ending in $", dollar_interpolator, "line 3:"),
    ("two cases on one line", spec("    \"x\" in {}; \"y\" in {}\n"), "line 3:"),
    ("a case declared twice", spec("    \"x\" in {}\n    \"x\" in {}\n"), "a case declared twice"),
    ("a dot-syntax heading", "class S {\n  \"A\".can {\n    \"x\" in {}\n  }\n}\n".into(), "line 2:"),
    ("a concatenated case name", spec("    \"x \" + name in {}\n"), "line 3:"),
    ("an ignored case", spec("    \"x\" ignore {}\n"), "line 3:"),
    ("a tagged ignored case", spec("    \"x\" taggedAs LongRunningTest ignore {}\n"), "line 3:"),
    ("a concatenated call with in pending", spec("    \"kept\" in {}\n    \"prefix \" + suffix() in pending\n"), "line 4:"),
    ("a concatenated call with in new Setup", spec("    \"prefix \" + suffix() in new Setup {\n    }\n"), "line 3:"),
    ("a concatenated call with a should heading", "class S {\n  \"A \" + suffix() should {\n    \"x\" in {}\n  }\n}\n".into(), "line 2:"),
    ("a concatenated case name over two lines", spec("    \"prefix \" +\n      \"suffix\" in {}\n"), "line 4:"),
    ("a bare string followed by taggedAs in", spec("    \"multiline case\"\n      .taggedAs(LongRunningTest) in {}\n"), "line 4:"),
    ("a bare string followed by in pending", spec("    \"multiline pending\"\n      in pending\n"), "line 4:"),
    ("a taggedAs followed by in pending", spec("    \"multiline tagged\" taggedAs LongRunningTest\n      in pending\n"), "line 4:"),
    ("a taggedAs followed by in new Setup", spec("    \"multiline tagged\" taggedAs LongRunningTest\n      in new Setup {\n      }\n"), "line 4:"),
    ("a concatenated identifier followed by in pending", spec("    \"prefix \" + name\n      in pending\n"), "line 4:"),
    ("a concatenated identifier followed by in new Setup", spec("    \"prefix \" + name\n      in new Setup {\n      }\n"), "line 4:"),
    ("a must heading with its brace on the next line", "class S {\n  \"A\" must\n  {\n    \"x\" in {}\n  }\n}\n".into(), "line 3:"),
    ("a concatenated must heading with its brace on the next line", "class S {\n  \"A \" + kind must\n  {\n    \"x\" in {}\n  }\n}\n".into(), "line 3:"),
    (
      "a TCK verification that inherits its cases",
      "class IterablePublisherTest extends PekkoPublisherVerification[Int] {\n  override def createPublisher(elements: Long) = ???\n}\n".into(),
      "no case is declared",
    ),
  ];
  for (label, source, reason) in table {
    let read = read(&source);
    assert!(matches!(&read, ScalaCases::Unreadable(r) if r.starts_with(reason)), "{label}: {read:?}");
  }
}

/// Pekko's `StreamTestKit.assertAllStagesStopped` (v2.0.0
/// stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:56)
/// runs its block once, so the line declares one case.
#[test]
fn a_case_in_assert_all_stages_stopped_is_read() {
  for line in [
    "\"x\" in assertAllStagesStopped {",
    "\"x\"  in   assertAllStagesStopped  {",
    "\"x\" in assertAllStagesStopped{",
    "\"x\" taggedAs LongRunningTest in assertAllStagesStopped {",
    "\"x\" in assertAllStagesStopped { // note",
  ] {
    let source = spec(&format!("    {line}\n      run()\n    }}\n    \"y\" in {{}}\n"));
    assert_eq!(read_headed(&source), cases(&[(Some("A must"), "x"), (Some("A must"), "y")]), "{line}");
  }
}

/// Only the exact word between `in` and a brace on the same line is read. Every line here is line 3
/// and is refused there, or on line 4 where the declaration goes on.
#[test]
fn a_case_body_that_is_not_exactly_the_wrapper_is_unreadable() {
  for (body, line) in [
    ("\"x\" in assertAllStagesStoppedX {\n    }", 3),
    ("\"x\" in assertAllStagesStoppe {\n    }", 3),
    ("\"x\" in AssertAllStagesStopped {\n    }", 3),
    ("\"x\" in assertAllStagesStoppe\u{434} {\n    }", 3),
    ("\"x\" in assertAllStagesStopped(materializer) {\n    }", 3),
    ("\"x\" in StreamTestKit.assertAllStagesStopped {\n    }", 3),
    ("\"x\" in assertAllStagesStopped.apply {\n    }", 3),
    ("\"x\" in assertAllStagesStopped new Setup {\n    }", 3),
    ("\"x\" in assertAllStagesStopped assertAllStagesStopped {\n    }", 3),
    ("\"x\" in within(1.second) assertAllStagesStopped {\n    }", 3),
    ("\"x\" in assertAllStagesStopped", 3),
    ("\"x\" in assertAllStagesStopped\n    {\n    }", 3),
    ("\"x\"\n      in assertAllStagesStopped {\n    }", 4),
    ("\"x\" in new Setup {\n    }", 3),
    ("\"x\" in pending", 3),
    ("\"x\" in withStages {\n    }", 3),
    ("\"x\" ignore assertAllStagesStopped {\n    }", 3),
    ("s\"x $i\" in assertAllStagesStopped {\n    }", 3),
    ("\"\"\"x\"\"\" in assertAllStagesStopped {\n    }", 3),
    ("\"x \" + name in assertAllStagesStopped {\n    }", 3),
    ("\"x\" in assertAllStagesStopped { }; \"y\" in { }", 3),
    ("\"x\" in assertAllStagesStopped { \"y\" in pending }", 3),
  ] {
    let reason = unreadable_reason(read(&spec(&format!("    {body}\n"))));
    assert!(reason.starts_with(&format!("line {line}:")), "{body}: {reason}");
  }
}

#[test]
fn a_triple_quoted_string_outside_a_name_is_read() {
  let source = "class S extends PekkoSpec(ConfigFactory.parseString(\"\"\"\n    a = 1\n    \"b\" in {}\n  \"\"\")) {\n  \"A\" must {\n    \"x\" in {}\n    \"y\" taggedAs TimingTest in {}\n  }\n}\n";
  let x_and_y = cases(&[(Some("A must"), "x"), (Some("A must"), "y")]);
  assert_eq!(read(source), x_and_y);
  for body in [
    "    \"x\" in { conf(s\"\"\"a = ${value(\"k\")} b = ${1 + 2}\"\"\") }\n    \"y\" in {}\n",
    "    \"x\" in { val s = s\"\"\"${\"{\"}\"\"\" }\n    \"y\" in {}\n",
    "    \"x\" in { val s = s$\"\"\"$${\"\"\" }\n    \"y\" in {}\n",
    "    \"x\" in { val pattern = \"\"\"${\"\"\" }\n    \"y\" in {}\n",
  ] {
    assert_eq!(read(&spec(body)), x_and_y, "{body}");
  }
}

#[test]
fn a_triple_quote_in_a_comment_or_a_plain_string_is_not_a_delimiter() {
  let source = spec(
    "    // \"\"\"\n    \"a\" in {}\n    // \"\"\"\n    \"b\" in {}\n    /* \"\"\" */\n    \"c\" in { x should be(\"\\\"\\\"\\\"\") }\n    val q = '\"'\n    \"d\" in {}\n",
  );
  assert_eq!(
    read(&source),
    cases(&[(Some("A must"), "a"), (Some("A must"), "b"), (Some("A must"), "c"), (Some("A must"), "d")])
  );
}

#[test]
fn the_counted_constructs_match_the_original_count() {
  let source = "class S extends PekkoSpec {\n  \"A\" must {\n    \"one\" in {}\n    \"two\" taggedAs LongRunningTest in {\n    }\n  }\n  } \"B\" must {\n    \"three\" in {}\n  }\n  it should \"four\" in {}\n  \"five\" in {\n    x should be(\"five\")\n  }\n}\n";
  assert_eq!(
    read(source),
    cases(&[
      (Some("A must"), "one"),
      (Some("A must"), "two"),
      (Some("B must"), "three"),
      (None, "four"),
      (None, "five")
    ])
  );
}

#[test]
fn require_heading_rejects_a_case_outside_a_heading() {
  assert_eq!(
    read_headed("class S {\n  \"one\" in {}\n}\n"),
    ScalaCases::Unreadable("line 2: a case outside a heading block".into())
  );
}

const ACTOR_MODEL_SPEC_SHAPE: &str = r#"object ActorModelSpec {
  class InterceptorStats {
    override def toString =
      "InterceptorStats(susp=" + suspensions +
      ",res=" + resumes + ",reg=" + registers +
      ",recv=" + msgsReceived
  }
}

abstract class ActorModelSpec {
  protected def dispatcherType: String

  "A " + dispatcherType must {
    "dynamically handle its own life cycle" in {}
    "not process messages for a suspended actor" in {}
  }
}

object DispatcherModelSpec {
  val config = {
    """
      boss { type = PinnedDispatcher }
    """ +
    "extra"
  }
}

class DispatcherModelSpec extends ActorModelSpec {
  override def dispatcherType = "Dispatcher"

  "A " + dispatcherType must {
    "process messages in parallel" in {}
  }
}

class BalancingDispatcherModelSpec extends ActorModelSpec {
  override def dispatcherType = "Balancing Dispatcher"

  "A " + dispatcherType must {
    "process messages in parallel" in {}
  }
}
"#;

/// #153: a string concatenation that declares nothing is ignored, and `"A " + dispatcherType
/// must {` resolves in-scope string literal bindings, keeping the expression when abstract. The
/// heading is the text before `: ` in a ledger case comment.
#[test]
fn string_concat_and_dynamic_headings_in_actor_model_spec_shape() {
  assert_eq!(
    read_headed(ACTOR_MODEL_SPEC_SHAPE),
    cases(&[
      (Some("\"A \" + dispatcherType must"), "dynamically handle its own life cycle"),
      (Some("\"A \" + dispatcherType must"), "not process messages for a suspended actor"),
      (Some("A Dispatcher must"), "process messages in parallel"),
      (Some("A Balancing Dispatcher must"), "process messages in parallel"),
    ])
  );
}

#[test]
fn probe_in_method_call_after_string_line_is_not_continuation() {
  let source = spec("    \"x\" in {\n      probe.expectMsg(\"later\")\n\n      in.sendComplete()\n    }\n");
  assert_eq!(read(&source), cases(&[(Some("A must"), "x")]));
}

#[test]
fn probe_indexed_in_call_after_parenthesized_call_is_not_continuation() {
  let source = spec("    \"x\" in {\n      probe.expectMsg(\"later\")\n      in(0).sendComplete()\n    }\n");
  assert_eq!(read(&source), cases(&[(Some("A must"), "x")]));
}

#[test]
fn triple_quoted_binding_does_not_register_empty_string() {
  let source = "class S {\n  val kind = \"\"\"Dispatcher\"\"\"\n  \"A \" + kind must {\n    \"x\" in {}\n  }\n}\n";
  assert_eq!(read_headed(source), cases(&[(Some("\"A \" + kind must"), "x")]));
}

#[test]
fn non_literal_inner_binding_shadows_outer_and_restores_on_scope_exit() {
  let source = "class Outer {\n  val kind = \"Outer\"\n  class Inner {\n    val kind = computeKind()\n    \"A \" + kind must {\n      \"x\" in {}\n    }\n  }\n  \"A \" + kind must {\n    \"y\" in {}\n  }\n}\n";
  assert_eq!(read_headed(source), cases(&[(Some("\"A \" + kind must"), "x"), (Some("A Outer must"), "y")]));
}

const MAILBOX_CONFIG_SPEC_SHAPE: &str = r#"abstract class MailboxSpec {
  def name: String

  name should {
    "create an unbounded mailbox" in {}
    "dequeue what was enqueued properly for bounded mailboxes" in {}
  }
}

class CustomMailboxSpec {
  "Dispatcher configuration" must {
    "support custom mailboxType" in {}
  }
}

class SingleConsumerOnlyMailboxVerificationSpec {
  "A SingleConsumerOnlyMailbox" should {
    "support pathological ping-ponging for the unbounded case" in within(30.seconds) {
      pathologicalPingPong("test-unbounded-dispatcher")
    }

    "support pathological ping-ponging for the bounded case" in within(30.seconds) {
      pathologicalPingPong("test-bounded-dispatcher")
    }
  }
}
"#;

/// #141: variable headings (`name should {`), `should` blocks and `in within(...) {` cases are
/// read, and in-scope literal bindings resolve variable headings.
#[test]
fn variable_headings_and_should_blocks_in_mailbox_config_spec_shape() {
  assert_eq!(
    read_headed(MAILBOX_CONFIG_SPEC_SHAPE),
    cases(&[
      (Some("name should"), "create an unbounded mailbox"),
      (Some("name should"), "dequeue what was enqueued properly for bounded mailboxes"),
      (Some("Dispatcher configuration must"), "support custom mailboxType"),
      (Some("A SingleConsumerOnlyMailbox should"), "support pathological ping-ponging for the unbounded case"),
      (Some("A SingleConsumerOnlyMailbox should"), "support pathological ping-ponging for the bounded case"),
    ])
  );
  let bound = "class ConcreteMailboxSpec {\n  lazy val name = \"The default mailbox implementation\"\n  name should {\n    \"create an unbounded mailbox\" in {}\n  }\n  \"A \" + kind should {\n    \"handle concatenated should\" in {}\n  }\n}\n";
  assert_eq!(
    read_headed(bound),
    cases(&[
      (Some("The default mailbox implementation should"), "create an unbounded mailbox"),
      (Some("\"A \" + kind should"), "handle concatenated should"),
    ])
  );
}

fn read_pekko_spec(relative: &str) -> Option<ScalaCases> {
  let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../pekko").join(relative);
  let text = std::fs::read_to_string(path).ok()?;
  Some(read_headed(&text))
}

fn count_and_has(read: &ScalaCases, expected: &[(&str, &str)]) -> usize {
  let ScalaCases::Read(found) = read else { panic!("{read:?}") };
  for (heading, name) in expected {
    let case = ScalaCase { heading: Some((*heading).to_owned()), name: (*name).to_owned() };
    assert!(found.contains(&case), "{case:?} in {found:?}");
  }
  found.len()
}

#[test]
fn the_real_pekko_actor_model_spec_reads_11_cases_when_present() {
  let Some(read) = read_pekko_spec("actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala")
  else {
    return;
  };
  let expected = [
    ("\"A \" + dispatcherType must", "not process messages for a suspended actor"),
    ("A Dispatcher must", "process messages in parallel"),
    ("A Balancing Dispatcher must", "process messages in parallel"),
  ];
  assert_eq!(count_and_has(&read, &expected), 11);
}

#[test]
fn the_real_pekko_mailbox_config_spec_reads_11_cases_when_present() {
  let Some(read) = read_pekko_spec("actor-tests/src/test/scala/org/apache/pekko/dispatch/MailboxConfigSpec.scala")
  else {
    return;
  };
  let expected = [
    ("name should", "create an unbounded mailbox"),
    ("name should", "dequeue what was enqueued properly for bounded mailboxes with pushTimeout"),
    ("Dispatcher configuration must", "support custom mailboxType"),
    ("A SingleConsumerOnlyMailbox should", "support pathological ping-ponging for the unbounded case"),
    ("A SingleConsumerOnlyMailbox should", "support pathological ping-ponging for the bounded case"),
  ];
  assert_eq!(count_and_has(&read, &expected), 11);
}

/// The specs whose ledger nodes are green because the wrapped cases are counted.
#[test]
fn the_real_pekko_stream_specs_with_wrapped_cases_are_read_when_present() {
  for (spec, heading, name, count) in [
    ("GraphConcatSpec", "Concat must", "correctly handle async errors in secondary upstream", 7),
    ("GraphZipSpec", "Zip must", "work in the happy case", 10),
    ("FlowZipAllSpec", "A zipAll for Flow must", "work for equal lengths", 3),
  ] {
    let path = format!("stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/{spec}.scala");
    let Some(read) = read_pekko_spec(&path) else {
      return;
    };
    assert_eq!(count_and_has(&read, &[(heading, name)]), count, "{spec}");
  }
}

/// Bindings are looked up by name, so many headings over many bindings are read.
#[test]
fn many_headings_over_many_bindings_are_read() {
  let n = 300;
  let mut source = String::from("class S {\n");
  for i in 0..n {
    source.push_str(&format!("  val kind{i} = \"K{i}\"\n"));
  }
  for i in 0..n {
    source.push_str(&format!("  \"A \" + kind{i} must {{\n    \"x\" in {{}}\n  }}\n"));
  }
  source.push_str("}\n");
  let ScalaCases::Read(found) = read(&source) else { panic!("{:?}", read(&source)) };
  assert_eq!(found.len(), n);
  assert!(found.contains(&ScalaCase { heading: Some(format!("A K{} must", n - 1)), name: "x".to_owned() }));
}
