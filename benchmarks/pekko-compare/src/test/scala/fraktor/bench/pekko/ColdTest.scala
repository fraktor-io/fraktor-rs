// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import scala.concurrent.duration.*

import com.typesafe.config.ConfigFactory
import org.scalatest.funsuite.AnyFunSuite

import TestTime.{ dilated, timeout }

/** The start of a process and the memory of idle actors. */
final class ColdTest extends AnyFunSuite:
  test("the first reply is announced once, and the trial prints the memory after it") {
    var announced = 0
    val json = ConfigFactory.parseString(ColdStart.run(timeout, () => announced += 1).json)
    assert(announced == 1)
    assert(json.getString("implementation") == "pekko_classic_jvm" && json.getString("trial") == "cold_ttfm")
    assert(json.getInt("figures.first_replies") == 1)
    assert(json.getDouble("figures.rss_kib") > 10 * 1024)
  }

  test("a first actor that does not answer, or answers without reading, fails the start") {
    val limit = 500.millis.dilated
    def failure(worker: ActorInit => Worker, timeout: FiniteDuration) =
      var announced = 0
      val message = intercept[ScenarioFailure](ColdStart.run(timeout, () => announced += 1, worker)).getMessage
      (message, announced)
    val deaf: ActorInit => Worker = init => new Worker(init) { override def receive(work: Work): Boolean = false }
    val idle: ActorInit => Worker = init =>
      new Worker(init) { override protected def record(value: Long): Unit = super.record(0) }
    assert(failure(deaf, limit) == (s"first reply: no reply within $limit", 0))
    assert(failure(idle, timeout) == ("first reply: received Tally(1,0) instead of Tally(1,42)", 1))
  }

  for (name, count) <- Density.names.zip(Plan.Smoke.density) do
    test(s"$name holds $count actors with --smoke and reports the memory before and after") {
      var calls = 0
      val json = ConfigFactory.parseString(Trial.run(Suite.Cold, name, Plan.Smoke, timeout, () => calls += 1).json)
      // The actor that loads the code, the idle actors and the end.
      assert(calls == 3)
      assert(json.getInt("figures.held_actors") == count)
      for figure <- Seq("base_rss_kib", "rss_kib", "max_rss_kib") do assert(json.getDouble(s"figures.$figure") > 10 * 1024)
    }

  test("the resident memory has the unit of the maximum") {
    val (resident, maximum) = (ResidentMemory.kib(), ProcessUsage.read().maxRssKib)
    // A wrong unit would be off by a factor of 1024.
    assert(resident > 10 * 1024 && resident < 2 * maximum)
  }

  test("the full numbers of actors are those in the names of the trials") {
    assert(Plan.Full.density.map(count => s"density_${count / 1_000}k") == Density.names)
  }
