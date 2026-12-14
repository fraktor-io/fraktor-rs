#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for stream_inventory case extraction, deps scan, and ledger draft edits."""

from __future__ import annotations

import argparse
import collections
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

SCRIPT_DIR = pathlib.Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import stream_inventory_deps  # noqa: E402
import stream_inventory_ledger  # noqa: E402
import stream_inventory_specs  # noqa: E402
from stream_inventory_specs import inspect_spec_text, parse_stream_java, parse_stream_scala  # noqa: E402


class StreamInventoryCaseExtractionTest(unittest.TestCase):
    def test_standard_must_in_is_legacy_verified_and_not_interpolated(self) -> None:
        src = """
class SimpleSpec extends StreamSpec {
  "A Flow" must {
    "map elements" in {
      1 + 1 should ===(2)
    }
    "filter elements" in {
      true should ===(true)
    }
  }
}
"""
        info = inspect_spec_text("stream-tests/src/test/scala/SimpleSpec.scala", src)
        self.assertEqual(info["case_count"], 2)
        self.assertTrue(info["legacy_accounted"])
        self.assertEqual(info["legacy_case_count"], 2)
        self.assertTrue(info["legacy_verified"])
        self.assertNotIn("interpolated_case", info["dynamic_flags"])

    def test_1_triple_quoted_strings_counted_and_legacy_verified(self) -> None:
        src = '''
class TripleQuoteSpec extends StreamSpec {
  val conf =
    """
      |pekko.stream.materializer.max-input-buffer-size = 16
    """.stripMargin

  "Config" must {
    "parse triple quotes" in {
      conf.nonEmpty should ===(true)
    }
    "handle second case" in {
      1 should ===(1)
    }
  }
}
'''
        info = inspect_spec_text("stream-tests/src/test/scala/TripleQuoteSpec.scala", src)
        self.assertEqual(info["case_count"], 2)
        # Since #153, non-declaration lines starting with a blanked triple-quoted string are skipped.
        self.assertTrue(info["legacy_accounted"])
        self.assertEqual(info["legacy_case_count"], 2)
        self.assertTrue(info["legacy_verified"])

    def test_2_should_block_counted_and_legacy_verified(self) -> None:
        src = """
class TypedStreamSpec extends AnyWordSpec {
  "ActorFlow" should {
    "ask a typed actor" in {
      ok()
    }
    "fail on timeout" in {
      ok()
    }
  }
}
"""
        info = inspect_spec_text("stream-typed/src/test/scala/TypedStreamSpec.scala", src)
        self.assertEqual(info["case_count"], 2)
        self.assertEqual(
            info["cases"], ["ActorFlow should :: ask a typed actor", "ActorFlow should :: fail on timeout"]
        )
        # Since #141, ledger_scala_cases parses should headings directly.
        self.assertTrue(info["legacy_accounted"])
        self.assertEqual(info["legacy_case_count"], 2)
        self.assertTrue(info["legacy_verified"])

    def test_3_in_expr_and_pending_counted_but_legacy_unverified(self) -> None:
        src = """
class FixtureInSpec extends StreamSpec {
  "Stage" must {
    "stop cleanly" in assertAllStagesStopped {
      ok()
    }
    "run with setup" in new TestSetup {
      ok()
    }
    "be pending" in pending
  }
}
"""
        info = inspect_spec_text("stream-tests/src/test/scala/FixtureInSpec.scala", src)
        self.assertEqual(info["case_count"], 3)
        self.assertIn("pending_case", info["dynamic_flags"])
        self.assertFalse(info["legacy_accounted"])
        self.assertFalse(info["legacy_verified"])

    def test_4_interpolated_loop_catches_legacy_silent_zero_false_positive(self) -> None:
        src = """
class GraphInterpreterPortsSpec extends StreamSpec {
  "Port states" must {
    for (chasing <- List(false, true)) {
      s"properly transition on push and pull (chasing = $chasing)" in new PortTestSetup(chasing) {
        ok()
      }
    }
  }
}
"""
        info = inspect_spec_text("stream-tests/src/test/scala/GraphInterpreterPortsSpec.scala", src)
        self.assertEqual(info["case_count"], 1)
        self.assertIn("has_loop", info["dynamic_flags"])
        self.assertIn("interpolated_case", info["dynamic_flags"])
        # Since #1846 ledger_scala_cases reports the file as unreadable instead of zero cases.
        self.assertFalse(info["legacy_accounted"])
        self.assertEqual(info["legacy_case_count"], 0)
        self.assertFalse(info["legacy_verified"])

    def test_5_java_junit5_ignores_block_commented_tests(self) -> None:
        src = """
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;

public class SourceSampleTest extends StreamTestJupiter {
  /*
  @Test
  public void commentedOutTest() {
  }
  */

  @Test
  public void mustMapElements() {
  }

  @ParameterizedTest
  void mustFilterElements(int n) {
  }
}
"""
        parsed = parse_stream_java(src)
        self.assertEqual(parsed["case_count"], 2)
        self.assertEqual(parsed["cases"], ["mustMapElements", "mustFilterElements"])
        info = inspect_spec_text("stream-tests/src/test/java/SourceSampleTest.java", src)
        self.assertIsNone(info["legacy_accounted"])
        self.assertFalse(info["legacy_verified"])

    def test_6_tck_inherited_suite_reports_zero_and_tck_base(self) -> None:
        src = """
package org.apache.pekko.stream.tck

class MapTest extends PekkoIdentityProcessorVerification[Int] {
  override def createIdentityProcessor(maxBufferSize: Int) = ???
  override def createElement(element: Int): Int = element
}
"""
        parsed = parse_stream_scala(src)
        self.assertEqual(parsed["case_count"], 0)
        self.assertEqual(parsed["tck_base"], "PekkoIdentityProcessorVerification")
        info = inspect_spec_text("stream-tests-tck/src/test/scala/MapTest.scala", src)
        self.assertFalse(info["legacy_verified"])

    def test_inherited_zero_case_spec_is_not_legacy_verified(self) -> None:
        src = """
package org.apache.pekko.stream.io.compression

class ZstdAutoFlushSpec extends ZstdSpec {
  override protected val autoFlush: Boolean = false
}
"""
        info = inspect_spec_text("stream-tests/src/test/scala/ZstdAutoFlushSpec.scala", src)
        self.assertEqual(info["case_count"], 0)
        self.assertFalse(info["legacy_verified"])

    def test_flatspec_behavior_of_disambiguates_duplicate_case_names(self) -> None:
        src = """
class MapAsyncPartitionedSpec extends AnyFlatSpec {
  behavior.of("MapAsyncPartitionedUnordered")
  it should "process elements in parallel by partition" in {
    ok()
  }

  behavior.of("MapAsyncPartitionedOrdered")
  it should "process elements in parallel by partition" in {
    ok()
  }
}
"""
        parsed = parse_stream_scala(src)
        self.assertEqual(
            parsed["cases"],
            [
                "MapAsyncPartitionedUnordered :: process elements in parallel by partition",
                "MapAsyncPartitionedOrdered :: process elements in parallel by partition",
            ],
        )


class StreamInventoryDepsAndLedgerTest(unittest.TestCase):
    def test_deps_detects_watch_pipe_to_and_root_grouped_imports(self) -> None:
        src = """
import org.apache.pekko.{Done, NotUsed}
class SampleStage {
  def start(): Unit = {
    context.watch(ref)
    future.pipeTo(replyTo)
  }
}
"""
        cat_hits = {k: {"title": t, "files": {}, "total_hits": 0} for k, t, _ in stream_inventory_deps.DEP_CATEGORIES}
        imports: collections.Counter[str] = collections.Counter()
        stream_inventory_deps._scan_file_deps("stream/src/main/Sample.scala", src, cat_hits, imports)
        self.assertGreater(cat_hits["supervision_and_actor_spawn"]["total_hits"], 0)
        self.assertGreater(cat_hits["actor_ref_stages"]["total_hits"], 0)
        self.assertGreater(cat_hits["ask_and_pipe"]["total_hits"], 0)
        self.assertEqual(imports["pekko.Done"], 1)
        self.assertEqual(imports["pekko.NotUsed"], 1)

    def test_surgical_edits_match_id_with_inline_yaml_comment(self) -> None:
        lines = [
            "- id: stream-tests/src/test/scala/FooSpec.scala # upstream\n",
            "  pekko:\n",
            "    test_cases_approx: 1\n",
        ]
        out = stream_inventory_ledger._apply_surgical_edits(lines, {"stream-tests/src/test/scala/FooSpec.scala": 5}, [])
        self.assertIn("    test_cases_approx: 5\n", out)

    def test_draft_ledger_refuses_same_path_for_unverified_json_even_in_dry_run(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ledger = pathlib.Path(td) / "nodes.yaml"
            original = "nodes:\n- id: stream-tests/src/test/scala/FooSpec.scala\n"
            ledger.write_text(original, encoding="utf-8")
            args = argparse.Namespace(
                pekko=td, ref="v2.0.0", ledger=str(ledger), unverified_json=str(ledger), dry_run=True
            )
            rc = stream_inventory_ledger.cmd_draft_ledger(args)
            self.assertNotEqual(rc, 0)
            self.assertEqual(ledger.read_text(encoding="utf-8"), original)

    def test_commands_pass_resolved_commit_not_ref_name(self) -> None:
        args = argparse.Namespace(pekko="/fake", ref="main", json=None)
        with (
            mock.patch.object(stream_inventory_specs, "git_resolve_commit", return_value="abc123") as m_res,
            mock.patch.object(stream_inventory_specs, "git_ls_tree", return_value=[]) as m_ls,
        ):
            stream_inventory_specs.cmd_specs(args)
            m_res.assert_called_once_with("/fake", "main")
            m_ls.assert_called_once_with("/fake", "abc123", stream_inventory_specs.STREAM_MODULES)


if __name__ == "__main__":
    unittest.main()
