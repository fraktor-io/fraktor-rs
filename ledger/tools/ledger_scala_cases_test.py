#!/usr/bin/env python3
"""Tests that ledger_scala_cases counts a Scala original only when it reads every case (issue #1846).

Before #1846 a file whose every case is ``s"..." in new Setup {`` (the original
GraphInterpreterPortsSpec.scala) passed as read with zero cases. A file the
parser cannot read in full now returns no case set and the reason.

    uv run --with pyyaml python3 ledger/tools/ledger_scala_cases_test.py
"""

import re
import sys
import tempfile
import time
import traceback
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import ledger_case_names  # noqa: E402
import ledger_scala_cases  # noqa: E402
from ledger_scala_cases import read_scala_cases, scan_unreadable_specs  # noqa: E402

# Lines 23-30 of Pekko v2.0.0 stream-tests/.../impl/fusing/GraphInterpreterPortsSpec.scala, cut short.
PORTS_SPEC = """class GraphInterpreterPortsSpec extends StreamSpec with GraphInterpreterSpecKit {
  "Port states" must {
    for (chasing <- List(false, true)) {
      s"properly transition on push and pull (chasing = $chasing)" in new PortTestSetup(chasing) {
        lastEvents() should be(Set.empty)
        out.isAvailable should be(false)
      }
    }
  }
}
"""


def _read(text, name="S.scala", **options):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / name
        path.write_text(text, encoding="utf-8")
        return read_scala_cases(path, **options)


def _spec(body):
    return 'class S extends PekkoSpec {\n  "A" must {\n' + body + "  }\n}\n"


def test_the_ports_spec_is_unreadable_not_zero_cases() -> None:
    read = _read(PORTS_SPEC)
    assert read.cases is None, read
    assert read.unreadable.startswith("line 4:") and "PortTestSetup" in read.unreadable, read.unreadable


# (label, Scala source, the reason begins with). Each construct of the six #1846 lists that
# the parser does not count.
UNREADABLE = [
    ("an interpolated name", _spec('    s"case $x" in {}\n'), "line 3:"),
    ("a loop of cases", _spec('    for (i <- 1 to 2) s"h $i" in {}\n'), "line 3:"),
    ("a helper that declares cases", _spec('    "x" in {}\n    def check(n: String) = n in {}\n'), "line 4:"),
    ("a when heading", 'class S {\n  "A" when {\n    "x" in {}\n  }\n}\n', "line 2:"),
    ("a can heading", 'class S {\n  "A" can {\n    "x" in {}\n  }\n}\n', "line 2:"),
    (
        "a helper that declares a should heading",
        _spec('    "x" in {}\n    def check(n: String) = n should {}\n'),
        "line 4:",
    ),
    (
        "a variable heading with another declaration on the same line",
        'class S {\n  name should { "x" in pending }\n}\n',
        "line 2:",
    ),
    (
        "a multiline variable should heading with brace on next line",
        'class S {\n  name should\n  {\n    "x" in {}\n  }\n}\n',
        "line 3:",
    ),
    (
        "a multiline identifier-led concatenated should heading",
        'class S {\n  prefix +\n    name should {\n      "x" in {}\n    }\n}\n',
        "line 3:",
    ),
    (
        "a multiline identifier-led concatenated must heading with string continuation",
        'class S {\n  prefix +\n    " suffix" must {\n      "x" in {}\n    }\n}\n',
        "line 3:",
    ),
    (
        "a three-line identifier-led concatenated heading",
        'class S {\n  prefix +\n    middle +\n    name should {\n      "x" in {}\n    }\n}\n',
        "line 4:",
    ),
    (
        "a multiline ++ concatenated heading",
        'class S {\n  "prefix" ++\n    "suffix" must {\n      "x" in {}\n    }\n}\n',
        "line 3:",
    ),
    (
        "a multiline + continuation after a val binding",
        'class S {\n  val result = "prefix" +\n    name must {\n      "x" in {}\n    }\n}\n',
        "line 3:",
    ),
    ("in assertAllStagesStopped", _spec('    "x" in assertAllStagesStopped {\n    }\n'), "line 3:"),
    ("in new Setup", _spec('    "x" in new Setup {\n    }\n'), "line 3:"),
    ("in pending", _spec('    "x" in pending\n'), "line 3:"),
    ("a triple-quoted case name", _spec('    """x""" in {}\n'), "line 3:"),
    ("a triple-quoted case name with a comment before in", _spec('    """x""" /* note */ in {}\n'), "line 3:"),
    ("a triple-quoted string that is not closed", _spec('    val c = """x\n'), "line 3:"),
    (
        "a triple-quoted string inside an interpolated expression",
        _spec(
            '    "x" in { val s = s"""${\n      """ignored\n      "fake" in {}\n      ignored"""\n    }"""; () }\n'
            '    "y" in {}\n'
        ),
        "line 3:",
    ),
    (
        "a triple-quoted string inside an expression of an interpolator ending in $",
        _spec(
            '    "x" in { val s = s$"""${\n      """ignored\n      "fake" in {}\n      ignored"""\n    }"""; () }\n'
            '    "y" in {}\n'
        ),
        "line 3:",
    ),
    ("two cases on one line", _spec('    "x" in {}; "y" in {}\n'), "line 3:"),
    ("a case declared twice", _spec('    "x" in {}\n    "x" in {}\n'), "a case declared twice"),
    ("a dot-syntax heading", 'class S {\n  "A".can {\n    "x" in {}\n  }\n}\n', "line 2:"),
    ("a concatenated case name", _spec('    "x " + name in {}\n'), "line 3:"),
    ("an ignored case", _spec('    "x" ignore {}\n'), "line 3:"),
    ("a tagged ignored case", _spec('    "x" taggedAs LongRunningTest ignore {}\n'), "line 3:"),
    (
        "a concatenated call with in pending alongside a valid case",
        _spec('    "kept" in {}\n    "prefix " + suffix() in pending\n'),
        "line 4:",
    ),
    ("a concatenated call with in new Setup", _spec('    "prefix " + suffix() in new Setup {\n    }\n'), "line 3:"),
    (
        "a concatenated call with should heading",
        'class S {\n  "A " + suffix() should {\n    "x" in {}\n  }\n}\n',
        "line 2:",
    ),
    ("a multiline concatenated case name", _spec('    "prefix " +\n      "suffix" in {}\n'), "line 4:"),
    (
        "a multiline bare string followed by taggedAs in",
        _spec('    "multiline case"\n      .taggedAs(LongRunningTest) in {}\n'),
        "line 4:",
    ),
    ("a multiline bare string followed by in pending", _spec('    "multiline pending"\n      in pending\n'), "line 4:"),
    (
        "a multiline taggedAs followed by in pending",
        _spec('    "multiline tagged" taggedAs LongRunningTest\n      in pending\n'),
        "line 4:",
    ),
    (
        "a multiline taggedAs followed by in new Setup",
        _spec('    "multiline tagged" taggedAs LongRunningTest\n      in new Setup {\n      }\n'),
        "line 4:",
    ),
    (
        "a multiline concatenated identifier followed by in pending",
        _spec('    "prefix " + name\n      in pending\n'),
        "line 4:",
    ),
    (
        "a multiline concatenated identifier followed by in new Setup",
        _spec('    "prefix " + name\n      in new Setup {\n      }\n'),
        "line 4:",
    ),
    (
        "a multiline must heading with brace on next line",
        'class S {\n  "A" must\n  {\n    "x" in {}\n  }\n}\n',
        "line 3:",
    ),
    (
        "a multiline concatenated must heading with brace on next line",
        'class S {\n  "A " + kind must\n  {\n    "x" in {}\n  }\n}\n',
        "line 3:",
    ),
    (
        "a TCK verification that inherits its cases",
        "class IterablePublisherTest extends PekkoPublisherVerification[Int] {\n"
        "  override def createPublisher(elements: Long) = ???\n}\n",
        "no case is declared",
    ),
]


def test_each_construct_the_parser_does_not_count_is_unreadable() -> None:
    for label, source, reason in UNREADABLE:
        read = _read(source)
        assert read.cases is None and read.unreadable.startswith(reason), (label, read)


def test_a_java_original_is_not_read_as_scala() -> None:
    read = _read("public class T {\n  @Test\n  public void a() {}\n}\n", name="T.java")
    assert read == (None, "not a Scala file"), read


def test_a_triple_quoted_string_outside_a_name_is_read() -> None:
    source = (
        'class S extends PekkoSpec(ConfigFactory.parseString("""\n'
        '    a = 1\n    "b" in {}\n  """)) {\n'
        '  "A" must {\n    "x" in {}\n    "y" taggedAs TimingTest in {}\n  }\n}\n'
    )
    read = _read(source)
    assert read == ({("A must", "x"), ("A must", "y")}, None), read
    interpolated = _spec('    "x" in { conf(s"""a = ${value("k")} b = ${1 + 2}""") }\n    "y" in {}\n')
    assert _read(interpolated) == ({("A must", "x"), ("A must", "y")}, None), _read(interpolated)
    braces = _spec('    "x" in { val s = s"""${"{"}""" }\n    "y" in {}\n')
    assert _read(braces) == ({("A must", "x"), ("A must", "y")}, None), _read(braces)
    escaped = _spec('    "x" in { val s = s$"""$${""" }\n    "y" in {}\n')
    assert _read(escaped) == ({("A must", "x"), ("A must", "y")}, None), _read(escaped)
    unprefixed = _spec('    "x" in { val pattern = """${""" }\n    "y" in {}\n')
    assert _read(unprefixed) == ({("A must", "x"), ("A must", "y")}, None), _read(unprefixed)


def test_a_triple_quote_in_a_comment_or_a_plain_string_is_not_a_delimiter() -> None:
    source = _spec(
        '    // """\n    "a" in {}\n    // """\n    "b" in {}\n'
        '    /* """ */\n    "c" in { x should be("\\"\\"\\"") }\n'
        '    val q = \'"\'\n    "d" in {}\n'
    )
    read = _read(source)
    assert read == ({("A must", n) for n in "abcd"}, None), read


def test_the_counted_constructs_match_the_original_count() -> None:
    """The constructs the parser counts, against the declarations a reader counts in the source."""
    source = (
        "class S extends PekkoSpec {\n"
        '  "A" must {\n    "one" in {}\n    "two" taggedAs LongRunningTest in {\n    }\n  }\n'
        '  } "B" must {\n    "three" in {}\n  }\n'
        '  it should "four" in {}\n'
        '  "five" in {\n    x should be("five")\n  }\n}\n'
    )
    read = _read(source)
    assert read.unreadable is None, read
    assert len(read.cases) == len(re.findall(r'"\s+(?:taggedAs \w+\s+)?in\b', source)) == 5, read.cases


def test_require_heading_rejects_a_case_outside_a_heading() -> None:
    read = _read('class S {\n  "one" in {}\n}\n', require_heading=True)
    assert read.cases is None and "outside a heading" in read.unreadable, read


ACTOR_MODEL_SPEC_SHAPE = '''object ActorModelSpec {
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
'''


def test_string_concat_and_dynamic_headings_in_actor_model_spec_shape() -> None:
    """Issue #153: non-declaration string concatenation (e.g. ActorModelSpec.scala:122)
    is ignored, and ``"A " + dispatcherType must {`` headings resolve in-scope string
    literal bindings when available and keep the expression when abstract."""
    read = _read(ACTOR_MODEL_SPEC_SHAPE, require_heading=True)
    assert read.unreadable is None, read
    expected = {
        ('"A " + dispatcherType must', "dynamically handle its own life cycle"),
        ('"A " + dispatcherType must', "not process messages for a suspended actor"),
        ("A Dispatcher must", "process messages in parallel"),
        ("A Balancing Dispatcher must", "process messages in parallel"),
    }
    assert read.cases == expected, read


def test_real_pekko_actor_model_spec_reads_11_cases_when_present() -> None:
    """When the v2.0.0 Pekko checkout is present, ActorModelSpec.scala reads all 11 cases."""
    repo_root = Path(__file__).resolve().parents[2]
    actor_model = repo_root / "pekko/actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala"
    if not actor_model.is_file():
        return
    read = read_scala_cases(actor_model, require_heading=True)
    assert read.unreadable is None, read
    assert len(read.cases) == 11, (len(read.cases), read.cases)
    assert ('"A " + dispatcherType must', "not process messages for a suspended actor") in read.cases
    assert ("A Dispatcher must", "process messages in parallel") in read.cases
    assert ("A Balancing Dispatcher must", "process messages in parallel") in read.cases


def test_dynamic_heading_matches_comment_attribution_and_case_string() -> None:
    """Acceptance criterion 3: headings from ActorModelSpec match ledger_case_names comments."""
    read = _read(ACTOR_MODEL_SPEC_SHAPE, require_heading=True)
    assert read.unreadable is None, read
    outside_case = '"A " + dispatcherType must: not process messages for a suspended actor'
    outside_comment = ledger_case_names.case_from_comments([outside_case])
    assert outside_comment == ledger_case_names.parse_case_string(outside_case)
    assert outside_comment in read.cases, (outside_comment, read.cases)
    parallel_case = "A Dispatcher must: process messages in parallel"
    parallel_comment = ledger_case_names.case_from_comments([parallel_case])
    assert parallel_comment == ledger_case_names.parse_case_string(parallel_case)
    assert parallel_comment in read.cases, (parallel_comment, read.cases)


def test_probe_in_method_call_after_string_line_is_not_continuation() -> None:
    """A member call on an identifier named ``in`` (e.g. TestPublisher.Probe ``in.sendComplete()``)
    after a line with a string literal is not a multiline case declaration."""
    source = _spec('    "x" in {\n      probe.expectMsg("later")\n\n      in.sendComplete()\n    }\n')
    assert _read(source) == ({("A must", "x")}, None), _read(source)


def test_probe_indexed_in_call_after_parenthesized_call_is_not_continuation() -> None:
    """An ordinary parenthesized call containing a string literal (e.g. ``probe.expectMsg("later")``)
    followed by ``in(0).sendComplete()`` is not a multiline case declaration."""
    source = _spec('    "x" in {\n      probe.expectMsg("later")\n      in(0).sendComplete()\n    }\n')
    assert _read(source) == ({("A must", "x")}, None), _read(source)


def test_long_string_concatenation_is_linear_and_rejects_suffix_call_declaration() -> None:
    """Ordinary 25-term string concatenation scans linearly without ReDoS backtracking,
    while a concatenated declaration ending in ``suffix() in pending`` is still rejected."""
    terms = " + ".join(f"term{i}" for i in range(25))
    benign = _spec(f'    "x" in {{\n      val msg = "prefix" + {terms}\n      assert(msg.nonEmpty)\n    }}\n')
    t0 = time.perf_counter()
    read_benign = _read(benign)
    elapsed_benign = time.perf_counter() - t0
    assert read_benign == ({("A must", "x")}, None), read_benign
    assert elapsed_benign < 0.5, f"expected linear scan, took {elapsed_benign:.3f}s"

    decl_line = '"" + ' + terms
    t1 = time.perf_counter()
    count = ledger_scala_cases._count_scala_declarations(decl_line)
    elapsed_scan = time.perf_counter() - t1
    assert count == 0, count
    assert elapsed_scan < 0.005, f"expected sub-millisecond scan, took {elapsed_scan * 1000:.3f}ms"

    unreadable = _spec(f'    "kept" in {{}}\n    "prefix" + {terms} + suffix() in pending\n')
    t2 = time.perf_counter()
    read_unreadable = _read(unreadable)
    elapsed_unreadable = time.perf_counter() - t2
    assert read_unreadable.cases is None and read_unreadable.unreadable.startswith("line 4:"), read_unreadable
    assert elapsed_unreadable < 0.5, f"expected linear scan, took {elapsed_unreadable:.3f}s"


def test_triple_quoted_binding_does_not_register_empty_string() -> None:
    """A triple-quoted string binding blanked during preprocessing stays unresolved instead of
    resolving to an empty string literal."""
    source = 'class S {\n  val kind = """Dispatcher"""\n  "A " + kind must {\n    "x" in {}\n  }\n}\n'
    assert _read(source, require_heading=True) == ({('"A " + kind must', "x")}, None), _read(
        source, require_heading=True
    )


def test_non_literal_inner_binding_shadows_outer_and_restores_on_scope_exit() -> None:
    """An inner non-literal declaration shadows an outer literal binding until its scope closes."""
    source = (
        "class Outer {\n"
        '  val kind = "Outer"\n'
        "  class Inner {\n"
        "    val kind = computeKind()\n"
        '    "A " + kind must {\n'
        '      "x" in {}\n'
        "    }\n"
        "  }\n"
        '  "A " + kind must {\n'
        '    "y" in {}\n'
        "  }\n"
        "}\n"
    )
    read = _read(source, require_heading=True)
    assert read == ({('"A " + kind must', "x"), ("A Outer must", "y")}, None), read


def test_scan_unreadable_specs_lists_unreadable_and_skips_readable() -> None:
    """Shift-left scan reports unreadable specs with reasons and omits readable ones."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "GoodSpec.scala").write_text(ACTOR_MODEL_SPEC_SHAPE, encoding="utf-8")
        (root / "BadSpec.scala").write_text(PORTS_SPEC, encoding="utf-8")
        report = scan_unreadable_specs(
            root, ["GoodSpec.scala", "BadSpec.scala", "MissingSpec.scala", "IgnoredTest.java"], require_heading=True
        )
    assert len(report) == 2, report
    assert report[0][0] == "BadSpec.scala" and report[0][1].startswith("line 4:"), report
    assert report[1] == ("MissingSpec.scala", "missing original source"), report


MAILBOX_CONFIG_SPEC_SHAPE = """abstract class MailboxSpec {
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
"""


def test_variable_headings_and_should_blocks_in_mailbox_config_spec_shape() -> None:
    """Issue #141: variable headings (``name should {``), ``should`` blocks, and ``in within(...) {``
    cases are parsed cleanly, and in-scope literal bindings resolve variable headings."""
    read = _read(MAILBOX_CONFIG_SPEC_SHAPE, require_heading=True)
    assert read.unreadable is None, read
    expected = {
        ("name should", "create an unbounded mailbox"),
        ("name should", "dequeue what was enqueued properly for bounded mailboxes"),
        ("Dispatcher configuration must", "support custom mailboxType"),
        ("A SingleConsumerOnlyMailbox should", "support pathological ping-ponging for the unbounded case"),
        ("A SingleConsumerOnlyMailbox should", "support pathological ping-ponging for the bounded case"),
    }
    assert read.cases == expected, read

    bound = (
        "class ConcreteMailboxSpec {\n"
        '  lazy val name = "The default mailbox implementation"\n'
        "  name should {\n"
        '    "create an unbounded mailbox" in {}\n'
        "  }\n"
        '  "A " + kind should {\n'
        '    "handle concatenated should" in {}\n'
        "  }\n"
        "}\n"
    )
    bound_read = _read(bound, require_heading=True)
    assert bound_read == (
        {
            ("The default mailbox implementation should", "create an unbounded mailbox"),
            ('"A " + kind should', "handle concatenated should"),
        },
        None,
    ), bound_read


def test_real_pekko_mailbox_config_spec_reads_11_cases_when_present() -> None:
    """When the v2.0.0 Pekko checkout is present, MailboxConfigSpec.scala reads all 11 cases."""
    repo_root = Path(__file__).resolve().parents[2]
    mailbox_spec = repo_root / "pekko/actor-tests/src/test/scala/org/apache/pekko/dispatch/MailboxConfigSpec.scala"
    if not mailbox_spec.is_file():
        return
    read = read_scala_cases(mailbox_spec, require_heading=True)
    assert read.unreadable is None, read
    assert len(read.cases) == 11, (len(read.cases), read.cases)
    assert ("name should", "create an unbounded mailbox") in read.cases
    assert ("name should", "dequeue what was enqueued properly for bounded mailboxes with pushTimeout") in read.cases
    assert ("Dispatcher configuration must", "support custom mailboxType") in read.cases
    assert (
        "A SingleConsumerOnlyMailbox should",
        "support pathological ping-ponging for the unbounded case",
    ) in read.cases
    assert (
        "A SingleConsumerOnlyMailbox should",
        "support pathological ping-ponging for the bounded case",
    ) in read.cases


def test_should_and_variable_heading_match_comment_attribution_and_case_string() -> None:
    """Headings from MailboxConfigSpec match ledger_case_names one-line comment attribution."""
    read = _read(MAILBOX_CONFIG_SPEC_SHAPE, require_heading=True)
    assert read.unreadable is None, read
    for case_str in (
        "name should: create an unbounded mailbox",
        "A SingleConsumerOnlyMailbox should: support pathological ping-ponging for the unbounded case",
    ):
        comment = ledger_case_names.case_from_comments([case_str])
        assert comment == ledger_case_names.parse_case_string(case_str), (case_str, comment)
        assert comment in read.cases, (comment, read.cases)


def test_the_test_rejects_the_parser_from_before_141() -> None:
    """Negative control: without variable heading, ``should``, and ``in within(...)`` support,
    MailboxConfigSpec constructs are rejected as unreadable."""
    orig_heading = ledger_scala_cases._SCALA_HEADING
    orig_case = ledger_scala_cases._SCALA_CASE
    orig_residual = ledger_scala_cases._SCALA_RESIDUAL
    ledger_scala_cases._SCALA_HEADING = re.compile(
        rf'^\s*("[^"]*"(?:\s*\+\s*{ledger_scala_cases._SCALA_HEADING_TERM})*)\s+(must)\s*\{{'
    )
    ledger_scala_cases._SCALA_CASE = re.compile(r'^\s*(?:it\s+should\s+)?"([^"]*)"(?:\s+taggedAs\b[^{]*?)?\s+in\s*\{')
    ledger_scala_cases._SCALA_RESIDUAL = re.compile(r"\b(?:in|ignore|must)\s*\{")
    try:
        var_heading = 'abstract class S {\n  def name: String\n  name should {\n    "x" in {}\n  }\n}\n'
        read_var = _read(var_heading, require_heading=True)
        assert read_var.cases is None and "outside a heading" in read_var.unreadable, read_var

        should_block = 'class S {\n  "A SingleConsumerOnlyMailbox" should {\n    "x" in {}\n  }\n}\n'
        read_should = _read(should_block, require_heading=False)
        assert read_should.cases is None and read_should.unreadable.startswith("line 2:"), read_should

        within_case = _spec('    "x" in within(30.seconds) {\n    }\n')
        read_within = _read(within_case, require_heading=True)
        assert read_within.cases is None and read_within.unreadable.startswith("line 3:"), read_within
    finally:
        ledger_scala_cases._SCALA_HEADING = orig_heading
        ledger_scala_cases._SCALA_CASE = orig_case
        ledger_scala_cases._SCALA_RESIDUAL = orig_residual


def test_the_test_rejects_the_parser_from_before_153() -> None:
    """Negative control: without concatenated-heading support, ActorModelSpec shape is unreadable."""
    orig_heading = ledger_scala_cases._SCALA_HEADING
    ledger_scala_cases._SCALA_HEADING = re.compile(r'^\s*"([^"]*)"\s+must\s*\{')
    try:
        read = _read(ACTOR_MODEL_SPEC_SHAPE, require_heading=True)
        assert read.cases is None and read.unreadable.startswith("line 13:"), read
    finally:
        ledger_scala_cases._SCALA_HEADING = orig_heading


def test_the_test_rejects_the_parser_from_before_1846() -> None:
    """Negative control: without the declaration scan and the empty-file rule, the ports spec
    passes as read with zero cases, which the first test rejects."""
    count_declarations, counted = ledger_scala_cases._count_scala_declarations, ledger_scala_cases._counted
    ledger_scala_cases._count_scala_declarations = lambda _rest: 0
    ledger_scala_cases._counted = lambda found: ledger_scala_cases.ScalaCases(set(found), None)
    try:
        assert _read(PORTS_SPEC) == (set(), None), "the parser before #1846 read the ports spec as zero cases"
        try:
            test_the_ports_spec_is_unreadable_not_zero_cases()
        except AssertionError:
            pass
        else:
            raise AssertionError("the test accepted the parser from before #1846")
    finally:
        ledger_scala_cases._count_scala_declarations, ledger_scala_cases._counted = count_declarations, counted


def main() -> int:
    tests = [
        test_the_ports_spec_is_unreadable_not_zero_cases,
        test_each_construct_the_parser_does_not_count_is_unreadable,
        test_a_java_original_is_not_read_as_scala,
        test_a_triple_quoted_string_outside_a_name_is_read,
        test_a_triple_quote_in_a_comment_or_a_plain_string_is_not_a_delimiter,
        test_the_counted_constructs_match_the_original_count,
        test_require_heading_rejects_a_case_outside_a_heading,
        test_string_concat_and_dynamic_headings_in_actor_model_spec_shape,
        test_real_pekko_actor_model_spec_reads_11_cases_when_present,
        test_dynamic_heading_matches_comment_attribution_and_case_string,
        test_probe_in_method_call_after_string_line_is_not_continuation,
        test_probe_indexed_in_call_after_parenthesized_call_is_not_continuation,
        test_long_string_concatenation_is_linear_and_rejects_suffix_call_declaration,
        test_triple_quoted_binding_does_not_register_empty_string,
        test_non_literal_inner_binding_shadows_outer_and_restores_on_scope_exit,
        test_scan_unreadable_specs_lists_unreadable_and_skips_readable,
        test_variable_headings_and_should_blocks_in_mailbox_config_spec_shape,
        test_real_pekko_mailbox_config_spec_reads_11_cases_when_present,
        test_should_and_variable_heading_match_comment_attribution_and_case_string,
        test_the_test_rejects_the_parser_from_before_141,
        test_the_test_rejects_the_parser_from_before_153,
        test_the_test_rejects_the_parser_from_before_1846,
    ]
    failures = 0
    for test in tests:
        try:
            test()
        except Exception:
            failures += 1
            print(f"FAIL {test.__name__}:")
            traceback.print_exc()
        else:
            print(f"ok   {test.__name__}")
    print(f"{len(tests) - failures} passed, {failures} failed")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
