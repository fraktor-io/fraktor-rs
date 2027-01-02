// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import java.lang.management.ManagementFactory

import scala.collection.immutable.TreeMap
import scala.concurrent.duration.FiniteDuration

/** Measures the latency of single requests. `tail.rs` of the driver is the same for `fraktor-rs`. */
object TailTrial:
  /** How many requests a batch of the warm-up has. */
  private val Batch = 200

  /** The share of the requests whose latency lies above p99.9. */
  private val Slowest = 0.001

  def run(name: String, plan: Plan, timeout: FiniteDuration, progress: () => Unit): Trial =
    val load = Load.values.find(_.id == name).getOrElse(unknownTrial(name))
    val collector = Collector.current()
    val clock = GcClock.calibrate(timeout)
    val threads = ManagementFactory.getThreadMXBean
    val service = TailLoad(load, timeout)
    progress()
    val batch = () =>
      service.run(Batch, plan.interval).recording.check(load): Unit
      progress()
    for _ <- 0 until plan.warmUpBatches do batch()
    // The rate is given, so steady throughput means that the system keeps up with it. Responses that are kept for a
    // while grow old and fill the heap until the collector cleans it up. That growth is part of the load.
    val windows = Sampler.warmUp(plan.steady.copy(maxHeapGrowth = Double.PositiveInfinity), batch)
    val pauses = GcPauses(clock)
    val (jvmBefore, before, generatorBefore) = (JvmTotals.read(), ProcessUsage.read(), threads.getCurrentThreadCpuTime)
    val measured = service.run(plan.requests, plan.interval)
    val (generator, after, jvmAfter) =
      (threads.getCurrentThreadCpuTime - generatorBefore, ProcessUsage.read(), JvmTotals.read())
    val paused = pauses.stop(timeout)
    val latencies = measured.recording.check(load)
    progress()
    service.shutdown()
    val figures = Vector(
      "measured_requests" -> plan.requests.toDouble,
      "wall_ns" -> measured.wall.toDouble,
      "cpu_user_ns" -> (after.user - before.user).toNanos.toDouble,
      "cpu_system_ns" -> (after.system - before.system).toNanos.toDouble,
      "generator_cpu_ns" -> generator.toDouble,
      "warm_up_windows" -> windows.size.toDouble,
      "warm_up_ms" -> windows.map(_.wall.toMillis).sum.toDouble,
      "jit_time_ms" -> (jvmAfter.compiling - jvmBefore.compiling).toMillis.toDouble,
    ) ++ correlate(measured.start, plan.interval.toNanos, latencies, paused)
    Trial(
      s"pekko_classic_jvm_${collector.id}",
      name,
      Vector.empty,
      figures,
      Trial.describeJvm(),
      Some(histogram(latencies)),
    )

  /** How often each latency occurred, in rising order. Only the 8 highest bits of a latency are kept, so that it is at
    * most 0.8% too low.
    */
  def histogram(latencies: Array[Long]): Vector[(Long, Long)] =
    val counts = latencies.foldLeft(TreeMap.empty[Long, Long]): (counts, latency) =>
      val dropped = math.max(64 - java.lang.Long.numberOfLeadingZeros(latency) - 8, 0)
      counts.updatedWith(latency >> dropped << dropped)(count => Some(count.getOrElse(0L) + 1))
    counts.toVector

  /** The pauses, and the share of all requests and of the slowest 0.1% that were under way during one. The requests were
    * due every `interval` nanoseconds from `start`.
    */
  def correlate(start: Long, interval: Long, latencies: Array[Long], pauses: Vector[Pause]): Vector[(String, Double)] =
    val starts = Array.tabulate(latencies.length)(index => start + index * interval)
    val ends = Array.tabulate(latencies.length)(index => starts(index) + latencies(index))
    val inPause = GcPauses.overlapping(starts, ends, pauses)
    val slowest = latencies.indices.sortBy(index => -latencies(index)).take(math.max((latencies.length * Slowest).toInt, 1))
    val lengths = pauses.map(pause => (pause.end - pause.start) / 1e6)
    Vector(
      "gc_pause_count" -> pauses.size.toDouble,
      "gc_pause_ms" -> lengths.sum,
      "gc_pause_max_ms" -> lengths.maxOption.getOrElse(0.0),
      "requests_in_gc_pct" -> inPause.count(identity) * 100.0 / latencies.length,
      "slowest_in_gc_pct" -> slowest.count(inPause) * 100.0 / slowest.size,
    )
