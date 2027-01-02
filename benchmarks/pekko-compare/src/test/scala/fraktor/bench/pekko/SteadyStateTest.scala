// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import scala.concurrent.duration.*

import org.scalatest.funsuite.AnyFunSuite

final class SteadyStateTest extends AnyFunSuite:
  private val rule = SteadyState(1.second, 5, 10.seconds, 60.seconds, 0.05, 0.01, 0.05)
  private val quiet = Window(1000, Duration.Zero, 1.second, Some(100))

  private def objection(windows: Seq[Window]): Option[String] = rule.objection(windows)

  test("ten equal windows are steady") {
    assert(objection(Seq.fill(10)(quiet)).isEmpty)
  }

  test("nine seconds are too short") {
    assert(objection(Seq.fill(9)(quiet)).contains("only 9 windows in 9000 ms"))
  }

  test("only the latest five windows count") {
    val cold = quiet.copy(batchesPerSecond = 10, compiling = 900.millis)
    assert(objection(Seq.fill(5)(cold) ++ Seq.fill(5)(quiet)).isEmpty)
    assert(objection(Seq.fill(6)(cold) ++ Seq.fill(4)(quiet)).exists(_.startsWith("throughput spread is 0.990")))
  }

  test("a speed that still rises is not steady") {
    val rising = Seq.tabulate(10)(step => quiet.copy(batchesPerSecond = 1000 + 20 * step))
    assert(objection(rising).exists(_.startsWith("throughput spread is 0.070")))
  }

  test("a busy JIT compiler is not steady") {
    val compiling = Seq.fill(10)(quiet.copy(compiling = 20.millis))
    assert(objection(compiling).exists(_.startsWith("JIT compilation share is 0.020")))
  }

  test("a heap that grows from collection to collection is not steady") {
    val growing = Seq.tabulate(10)(step => quiet.copy(heapAfterGc = Some(100L + 10 * step)))
    assert(objection(growing).exists(_.startsWith("growth of the heap after GC is 0.267")))
  }

  test("windows without a collection do not block") {
    assert(objection(Seq.fill(10)(quiet.copy(heapAfterGc = None))).isEmpty)
  }
