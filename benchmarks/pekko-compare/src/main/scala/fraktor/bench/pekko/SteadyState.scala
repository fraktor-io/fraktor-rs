// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import scala.concurrent.duration.*

/** What one window of the warm-up showed. `heapAfterGc` is absent when no collection ended in it. */
final case class Window(batchesPerSecond: Double, compiling: FiniteDuration, wall: FiniteDuration, heapAfterGc: Option[Long])

/** When the JVM counts as warmed up: the latest windows are equally fast, the JIT compiler has gone quiet and
  * the heap that survives a collection no longer grows.
  */
final case class SteadyState(
    window: FiniteDuration,
    windows: Int,
    minimum: FiniteDuration,
    limit: FiniteDuration,
    maxSpread: Double,
    maxCompiling: Double,
    maxHeapGrowth: Double):

  /** Why the warm-up has to go on, or `None` when the JVM is steady. */
  def objection(observed: Seq[Window]): Option[String] =
    val latest = observed.takeRight(windows)
    val elapsed = observed.map(_.wall).foldLeft(Duration.Zero)(_ + _)
    if latest.size < windows || elapsed < minimum then Some(s"only ${observed.size} windows in ${elapsed.toMillis} ms")
    else
      val rates = latest.map(_.batchesPerSecond).sorted
      val spread = (rates.last - rates.head) / rates(rates.size / 2)
      val compiling = latest.map(_.compiling.toNanos).sum.toDouble / latest.map(_.wall.toNanos).sum
      val heaps = latest.flatMap(_.heapAfterGc)
      val growth = if heaps.size < 2 then 0.0 else heaps.last.toDouble / heaps.head - 1
      Seq(
        ("throughput spread", spread, maxSpread),
        ("JIT compilation share", compiling, maxCompiling),
        ("growth of the heap after GC", growth, maxHeapGrowth),
      ).collectFirst { case (what, value, max) if !(value <= max) => f"$what is $value%.3f, above $max%.3f" }

object SteadyState:
  val Full: SteadyState = SteadyState(1.second, 5, 10.seconds, 120.seconds, 0.05, 0.01, 0.05)

  /** Runs the same code without waiting for a warm JVM. Its figures mean nothing. */
  val Smoke: SteadyState =
    val any = Double.PositiveInfinity
    SteadyState(20.millis, 2, 40.millis, 30.seconds, any, any, any)
