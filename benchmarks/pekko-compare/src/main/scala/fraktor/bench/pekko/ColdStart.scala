// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import java.nio.file.{ Files, Path }

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** Starts the actor system and one actor, and prints a line as soon as the actor has answered. The driver measures the
  * time from before the start of the process to that line.
  */
object ColdStart:
  private val Probe = 42L

  def main(args: Array[String]): Unit =
    try println(run(30.seconds, () => println("first reply")).json)
    catch
      case NonFatal(failure) =>
        System.err.println(failure)
        // The threads of the actor system would keep the process alive.
        sys.exit(1)

  /** Calls `announce` when the first actor has answered. */
  def run(timeout: FiniteDuration, announce: () => Unit, worker: ActorInit => Worker = Worker(_)): Trial =
    val backend = ClassicBackend(timeout, worker)
    val stopped = replies[Receipt]()
    val actor = backend.spawnBatch(Vector(ActorInit(0, stopped, None))).head
    val reply = replies[Receipt]()
    actor.send(Work.Probe(Probe, reply))
    val receipt = awaitReply(reply, "first reply", timeout)
    announce()
    val figures = Vector(
      "first_replies" -> receipt.tally.count.toDouble,
      "rss_kib" -> ResidentMemory.kib().toDouble,
      "max_rss_kib" -> ProcessUsage.read().maxRssKib.toDouble,
    )
    check(receipt.tally, Tally(1, Probe), "first reply")
    actor.send(Work.Stop)
    awaitReply(stopped, "stop", timeout): Unit
    val undelivered = backend.shutdown()
    if undelivered != 0 then throw ScenarioFailure(s"$undelivered messages became dead letters")
    Trial(backend.name, "cold_ttfm", Vector.empty, figures, Trial.describeJvm())

/** The memory of this process that is resident now. `getrusage` only knows the maximum. */
object ResidentMemory:
  private val Status = Path.of("/proc/self/status")

  def kib(): Long =
    val text =
      if Files.exists(Status) then
        Files.readAllLines(Status).asScala.find(_.startsWith("VmRSS:")).fold("")(_.stripPrefix("VmRSS:"))
      else
        val ps = ProcessBuilder("ps", "-o", "rss=", "-p", ProcessHandle.current().pid().toString).start()
        String(ps.getInputStream.readAllBytes())
    text.trim.takeWhile(_.isDigit).toLongOption.getOrElse(throw ScenarioFailure(s"no resident set size in [$text]"))
