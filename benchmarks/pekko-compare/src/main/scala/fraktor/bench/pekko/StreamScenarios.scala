// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import scala.concurrent.duration.FiniteDuration

import org.apache.pekko.stream.QueueOfferResult

/** The scenarios of `benchmarks/stream-compare/benches/stream_compare/scenarios.rs`, with the same checks. */
final class StreamScenarios(backend: StreamBackend, timeout: FiniteDuration) extends Workloads:
  override val name: String = backend.name

  override def run(scenario: String, batches: Repeat): Unit =
    val workload = Workload.values.find(_.id == scenario).getOrElse(unknownTrial(scenario))
    val done = replies[StreamTally]()
    val start = backend.prepare(workload, done)
    val check = workload.check
    batches.repeat: () =>
      start()
      check(awaitReply(done, "stream completion", timeout))
    if done.poll() != null then throw ScenarioFailure(s"$scenario: a stream completed twice")

  /** Materializes `count` streams, waits until each has passed one element, runs `holding`, and completes them. */
  override def hold(count: Int)(holding: => Unit): Unit =
    val seen = replies[Long]()
    val done = replies[StreamTally]()
    val queues = backend.open(count, seen, done)
    for (queue, id) <- queues.zipWithIndex do
      val result = queue.offer(id.toLong)
      if result != QueueOfferResult.Enqueued then throw ScenarioFailure(s"an idle stream answered $result")
    val passed = Vector.fill(count)(awaitReply(seen, "first element", timeout))
    if passed.sorted != Vector.range(0L, count.toLong) then throw ScenarioFailure("invalid or repeated first element")
    holding
    queues.foreach(_.complete())
    val tallies = Vector.fill(count)(awaitReply(done, "completion of an idle stream", timeout))
    // Every stream reports its number plus one.
    if tallies.sortBy(_.checksum) != Vector.tabulate(count)(id => StreamTally(1, 1, id + 1L)) then
      throw ScenarioFailure("an idle stream lost, repeated or changed its element")

  override def shutdown(): Unit = backend.shutdown()
