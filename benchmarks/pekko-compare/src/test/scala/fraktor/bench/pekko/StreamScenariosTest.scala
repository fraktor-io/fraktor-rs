// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.{ ExecutionContext, Future }

import org.apache.pekko.stream.scaladsl.Flow
import org.scalatest.funsuite.AnyFunSuite

import TestTime.timeout

/** Runs the workloads on a real actor system, with correct and with deliberately broken operators. */
final class StreamScenariosTest extends AnyFunSuite:
  import Workload.*

  /** What a correct run reports, without the number of aggregates. `runner_test.rs` has the same numbers for Rust. */
  private val expected = Seq(
    LinearPipeline -> StreamTally(5_000, 5_000, -4_529_386_974_743_178_472L),
    BoundedBackpressure -> StreamTally(10_000, 10_000, 1_939_992_608_570_530_646L),
    MapAsync -> StreamTally(10_000, 10_000, 4_615_637_259_344_026_520L),
    MapAsyncUnordered -> StreamTally(10_000, 10_000, 149_985_000),
    Batch -> StreamTally(313, 10_000, 49_995_000),
    Conflate -> StreamTally(1, 10_000, 49_995_000),
  )

  private def run(workload: Workload, stages: Stages, batches: Int = 1): Unit =
    val scenarios = StreamScenarios(StreamBackend(timeout, stages), timeout)
    try scenarios.run(workload.id, batch => for _ <- 0 until batches do batch())
    finally scenarios.shutdown()

  private def failure(workload: Workload, stages: Stages): String =
    intercept[ScenarioFailure](run(workload, stages)).getMessage

  for (workload, tally) <- expected do
    test(s"${workload.id} receives every element of repeated batches") {
      run(workload, Stages(), batches = 3)
    }

    test(s"${workload.id} accepts the known tally and no other") {
      workload.check(tally)
      for wrong <- Seq(
          tally.copy(elements = tally.elements - 1),
          tally.copy(checksum = tally.checksum + 1),
          tally.copy(items = tally.items - 1),
          tally.copy(items = 10_001),
        )
      do intercept[ScenarioFailure](workload.check(wrong)): Unit
    }

    test(s"${workload.id} reports a dropped element") {
      val message = failure(workload, DroppingStages())
      assert(message.startsWith(s"${workload.id}: received StreamTally("), message)
      val dropped = if workload == LinearPipeline then 4_999 else 9_999
      assert(message.contains(s",$dropped,"), message)
    }

  for (workload, _) <- expected.take(3) do
    test(s"${workload.id} reports two elements in the wrong order") {
      val message = failure(workload, SwappingStages())
      assert(message.startsWith(s"${workload.id}: received StreamTally("), message)
    }

  test("the order does not matter to the other workloads") {
    for (workload, _) <- expected.drop(3) do run(workload, SwappingStages())
  }

  for workload <- Seq(Batch, Conflate) do
    val fewest = if workload == Batch then 313 else 1

    test(s"${workload.id} reports missing aggregation") {
      assert(failure(workload, SingleStages()) == s"${workload.id}: 10000 items, not $fewest to 9999")
    }

    test(s"${workload.id} accepts $fewest to 9999 aggregates") {
      val tally = StreamTally(0, 10_000, 49_995_000)
      for items <- Seq(fewest, 9_999) do workload.check(tally.copy(items = items))
      for items <- Seq(fewest - 1, 10_000) do
        val message = intercept[ScenarioFailure](workload.check(tally.copy(items = items))).getMessage
        assert(message == s"${workload.id}: $items items, not $fewest to 9999")
    }

    test(s"${workload.id} does the work of the slow consumer and keeps few aggregates waiting") {
      val stages = CountingStages()
      run(workload, stages)
      assert(stages.discarded != 0)
      // One in the buffer and the one that the operator hands on. A buffer of 16 would hold more.
      assert(stages.maxWaiting == 2)
    }

  test("the buffer of bounded_backpressure lets the source run 64 elements ahead") {
    val stages = CountingStages()
    run(BoundedBackpressure, stages)
    // Without the attribute it would be 16, the default of Pekko.
    assert(stages.maxAhead == 64)
  }

  for workload <- Seq(MapAsync, MapAsyncUnordered) do
    test(s"${workload.id} gets futures that are not completed, 8 at a time") {
      val stages = ObservingStages(identity)
      run(workload, stages)
      assert(stages.taken.get == 10_000)
      assert(stages.completedAtOnce.get == 0)
      assert(stages.maxInFlight == 8)
    }

    test(s"${workload.id}: completed futures would be seen") {
      val stages = ObservingStages(_ => Future.successful(0L))
      assert(failure(workload, stages).startsWith(s"${workload.id}: received StreamTally("))
      assert(stages.completedAtOnce.get == 10_000)
    }

  test("idle streams are held until they have been told to complete") {
    val scenarios = StreamScenarios(StreamBackend(timeout), timeout)
    var held = 0
    scenarios.hold(16)(held += 1)
    scenarios.shutdown()
    assert(held == 1)
  }

/** Loses an element that `linear_pipeline` keeps. */
private final class DroppingStages extends Stages:
  override def elements: Iterator[Long] = super.elements.filter(_ != 1234)

/** Swaps two elements that `linear_pipeline` keeps. */
private final class SwappingStages extends Stages:
  override def elements: Iterator[Long] = super.elements.map:
    case 1234  => 1236
    case 1236  => 1234
    case value => value

/** Hands every element on as an aggregate of its own. */
private final class SingleStages extends Stages:
  override def batch = Flow[Long].map(seed)
  override def conflate = batch

/** Counts what is on its way to the slow consumer. All of it happens on the one thread of the streams. */
private final class CountingStages extends Stages:
  private var emitted = 0
  private var aggregates = 0
  @volatile var maxAhead = 0
  @volatile var maxWaiting = 0

  override def elements: Iterator[Long] = super.elements.map: value =>
    emitted += 1
    value

  override def appendSlowly(tally: StreamTally, value: Long): StreamTally =
    maxAhead = maxAhead.max(emitted - tally.items.toInt)
    super.appendSlowly(tally, value)

  override def seed(value: Long): StreamTally =
    aggregates += 1
    super.seed(value)

  override def mergeSlowly(tally: StreamTally, aggregate: StreamTally): StreamTally =
    maxWaiting = maxWaiting.max(aggregates - tally.items.toInt)
    super.mergeSlowly(tally, aggregate)

/** Looks at every future when the operator gets it, after `replace` may have exchanged it. */
private final class ObservingStages(replace: Future[Long] => Future[Long]) extends Stages:
  val taken = AtomicInteger()
  val completedAtOnce = AtomicInteger()
  private val inFlight = AtomicInteger()
  @volatile var maxInFlight = 0

  override def scale(value: Long): Long =
    inFlight.decrementAndGet(): Unit
    super.scale(value)

  override def transform(value: Long)(using ExecutionContext): Future[Long] =
    val future = replace(super.transform(value))
    taken.incrementAndGet(): Unit
    if future.isCompleted then completedAtOnce.incrementAndGet(): Unit
    maxInFlight = maxInFlight.max(inFlight.incrementAndGet())
    future
