// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import scala.concurrent.duration.*

/** Runs one trial in this process and prints it as the last line of standard output. */
object Main:
  private val Timeout = 30.seconds

  /** Ends a trial that hangs in spite of the timeout of every reply. */
  private val TrialLimit = 170.seconds

  def main(args: Array[String]): Unit =
    val (plan, names) = if args.contains("--smoke") then (Plan.Smoke, args.filter(_ != "--smoke")) else (Plan.Full, args)
    names match
      case Array(name) =>
        Thread
          .ofPlatform()
          .daemon()
          .start: () =>
            Thread.sleep(TrialLimit.toMillis)
            System.err.println(s"the trial did not end within $TrialLimit")
            Runtime.getRuntime.halt(1)
        try println(Trial.run(name, plan, Timeout, () => ClassicBackend(Timeout)).json)
        catch
          case failure: Exception =>
            System.err.println(failure)
            sys.exit(1)
      case _ =>
        System.err.println(s"usage: [--smoke] <${Scenario.values.map(_.id).mkString("|")}|resources>")
        sys.exit(2)
