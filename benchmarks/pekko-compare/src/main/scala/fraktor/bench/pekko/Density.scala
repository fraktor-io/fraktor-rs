// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import scala.concurrent.duration.FiniteDuration

/** The memory of a process with many idle actors, each of which has answered one message. */
object Density:
  /** The trials, in the order of the numbers in `Plan.density`. */
  val names: Seq[String] = Seq("density_1k", "density_10k", "density_100k")

  def run(name: String, plan: Plan, timeout: FiniteDuration, progress: () => Unit): Trial =
    val count = names.zip(plan.density).collectFirst { case (`name`, count) => count }.getOrElse(unknownTrial(name))
    val actors = Scenarios(ClassicBackend(timeout), timeout)
    // Loads the code that creates, asks and stops actors, which must not count as memory of the actors.
    actors.hold(1)(Thread.sleep(plan.settle.toMillis))
    progress()
    val base = ResidentMemory.kib()
    var resident = 0L
    actors.hold(count):
      progress()
      Thread.sleep(plan.settle.toMillis)
      resident = ResidentMemory.kib()
    val figures = Vector(
      "held_actors" -> count.toDouble,
      "base_rss_kib" -> base.toDouble,
      "rss_kib" -> resident.toDouble,
      "max_rss_kib" -> ProcessUsage.read().maxRssKib.toDouble,
    )
    progress()
    actors.shutdown()
    Trial(actors.name, name, Vector.empty, figures, Trial.describeJvm())
