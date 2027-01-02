// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import scala.concurrent.duration.*

import org.scalatest.funsuite.AnyFunSuite

import TestTime.timeout

final class GcPausesTest extends AnyFunSuite:
  private val g1 = Seq("G1 Young Generation", "G1 Concurrent GC", "G1 Old Generation")
  private val z = Seq("ZGC Minor Cycles", "ZGC Minor Pauses", "ZGC Major Cycles", "ZGC Major Pauses")

  test("the collector is the one that runs, and no other") {
    assert(Collector.of(g1) == Collector.G1)
    assert(Collector.of(z) == Collector.Z)
    for beans <- Seq(Seq("Copy", "MarkSweepCompact"), Seq("PS MarkSweep", "PS Scavenge"), g1 ++ z, Seq.empty) do
      val message = intercept[ScenarioFailure](Collector.of(beans)).getMessage
      assert(message == s"the tail suite knows no collector with the beans ${beans.mkString(", ")}")
  }

  test("the cycles of ZGC, during which the application runs, are no pauses") {
    assert(z.filter(Collector.Z.pauses) == Seq("ZGC Minor Pauses", "ZGC Major Pauses"))
    assert(g1.forall(Collector.G1.pauses))
  }

  test("a pause is recorded at the time at which it happened") {
    val clock = GcClock.calibrate(timeout)
    // The clock of the collector counts whole milliseconds, and the calibration may be off by another one.
    val uncertainty = 2.millis.toNanos
    for _ <- 0 until 5 do
      val pauses = GcPauses(clock)
      val before = System.nanoTime()
      System.gc()
      val after = System.nanoTime()
      val recorded = pauses.stop(timeout)
      assert(recorded.nonEmpty)
      for Pause(start, end) <- recorded do
        assert(start <= end && start >= before - uncertainty && end <= after + uncertainty)
  }

  test("an interval overlaps a pause when it reaches into it from either side") {
    val ms = 1_000_000L
    val starts = Array(0L, 10 * ms, 20 * ms, 30 * ms, 40 * ms)
    val ends = Array(25 * ms, 11 * ms, 21 * ms, 31 * ms, 41 * ms)
    def overlapping(pauses: Pause*) = GcPauses.overlapping(starts, ends, pauses.toVector).toSeq
    assert(overlapping() == Seq.fill(5)(false))
    assert(overlapping(Pause(24 * ms, 26 * ms)) == Seq(true, false, false, false, false))
    assert(overlapping(Pause(15 * ms, 30 * ms)) == Seq(true, false, true, true, false))
    // Within the uncertainty of one millisecond at the start and two at the end.
    assert(overlapping(Pause(42 * ms, 43 * ms), Pause(7 * ms, 8 * ms)) == Seq(true, false, false, false, true))
  }

  test("slow requests in a pause stand out from the others") {
    // 1,000 requests, one every 1 ms. Those due from 500 ms on wait until the pause ends at 520 ms.
    val ms = 1_000_000L
    val latencies = Array.tabulate(1_000)(index => if index >= 500 && index < 520 then (520 - index) * ms else 1_000L)
    def figures(pauses: Pause*) = TailTrial.correlate(7, ms, latencies, pauses.toVector).toMap
    val related = figures(Pause(7 + 500 * ms, 7 + 520 * ms))
    assert(related("gc_pause_count") == 1 && related("gc_pause_ms") == 20 && related("gc_pause_max_ms") == 20)
    assert(related("slowest_in_gc_pct") == 100)
    assert(related("requests_in_gc_pct") > 2 && related("requests_in_gc_pct") < 2.5)
    assert(figures(Pause(100 * ms, 101 * ms))("slowest_in_gc_pct") == 0)
    assert(figures().values.forall(_ == 0))
  }
