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
import traceback
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import ledger_scala_cases  # noqa: E402
from ledger_scala_cases import read_scala_cases  # noqa: E402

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
    ("a should heading", 'class S {\n  "A" should {\n    "x" in {}\n  }\n}\n', "line 2:"),
    ("a when heading", 'class S {\n  "A" when {\n    "x" in {}\n  }\n}\n', "line 2:"),
    ("a can heading", 'class S {\n  "A" can {\n    "x" in {}\n  }\n}\n', "line 2:"),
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


def test_the_test_rejects_the_parser_from_before_1846() -> None:
    """Negative control: without the declaration scan and the empty-file rule, the ports spec
    passes as read with zero cases, which the first test rejects."""
    declaration, counted = ledger_scala_cases._SCALA_DECLARATION, ledger_scala_cases._counted
    ledger_scala_cases._SCALA_DECLARATION = re.compile(r"(?!)")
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
        ledger_scala_cases._SCALA_DECLARATION, ledger_scala_cases._counted = declaration, counted


def main() -> int:
    tests = [
        test_the_ports_spec_is_unreadable_not_zero_cases,
        test_each_construct_the_parser_does_not_count_is_unreadable,
        test_a_java_original_is_not_read_as_scala,
        test_a_triple_quoted_string_outside_a_name_is_read,
        test_a_triple_quote_in_a_comment_or_a_plain_string_is_not_a_delimiter,
        test_the_counted_constructs_match_the_original_count,
        test_require_heading_rejects_a_case_outside_a_heading,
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
