// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import java.util.concurrent.atomic.AtomicLong

import scala.concurrent.duration.*

/** Detects a trial that hangs. A trial may take as long as it needs, as long as the time between two calls of
  * `progress` stays below `limit`.
  */
final class Watchdog(limit: FiniteDuration, clock: () => Long = () => System.nanoTime()):
  private val latest = AtomicLong(clock())

  def progress(): Unit = latest.set(clock())

  /** The time until the trial counts as stalled, which is not positive once it does. */
  def remaining: FiniteDuration = limit - (clock() - latest.get()).nanos

  /** Calls `onStall` once, from a thread of its own, when the trial has stalled. */
  def start(onStall: () => Unit): Unit =
    Thread
      .ofPlatform()
      .daemon()
      .name("compare-watchdog")
      .start: () =>
        var left = remaining
        while left > Duration.Zero do
          // Sleeping until the deadline keeps the thread from disturbing the measurement.
          Thread.sleep(left.toMillis + 1)
          left = remaining
        onStall()
