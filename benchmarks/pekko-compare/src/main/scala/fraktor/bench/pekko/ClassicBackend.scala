// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import java.util.concurrent.BlockingQueue

import scala.concurrent.Await
import scala.concurrent.duration.FiniteDuration

import com.typesafe.config.ConfigFactory
import org.apache.pekko.actor.{ Actor, ActorRef, ActorSystem, AllDeadLetters, Props, SupervisorStrategy }
import org.apache.pekko.pattern.gracefulStop

private final case class SpawnBatch(actors: Vector[ActorInit], reply: BlockingQueue[Vector[ActorRef]])

private final class Guardian(worker: ActorInit => Worker) extends Actor:
  override val supervisorStrategy: SupervisorStrategy = SupervisorStrategy.stoppingStrategy

  override def receive: Receive = { case SpawnBatch(actors, reply) =>
    reply.put(actors.map(init => context.actorOf(Props(worker(init)))))
  }

private final case class ReadUndelivered(reply: BlockingQueue[Long])

private final class DeadLetterCounter extends Actor:
  private var undelivered = 0L

  override def receive: Receive = {
    case _: AllDeadLetters      => undelivered += 1
    case ReadUndelivered(reply) => reply.put(undelivered)
  }

/** Apache Pekko's classic actors on one dispatcher thread, as `fraktor_classic_std` runs. */
final class ClassicBackend(timeout: FiniteDuration, worker: ActorInit => Worker = Worker(_)) extends Backend:
  override val name: String = "pekko_classic_jvm"

  private val system = ActorSystem("CompareClassic", ClassicBackend.config)
  private val guardian = system.actorOf(Props(Guardian(worker)))
  private val deadLetters = system.actorOf(Props(DeadLetterCounter()))
  system.eventStream.subscribe(deadLetters, classOf[AllDeadLetters])

  override def spawnBatch(actors: Vector[ActorInit]): Vector[ActorRef] =
    val reply = replies[Vector[ActorRef]]()
    guardian.tell(SpawnBatch(actors, reply), ActorRef.noSender)
    awaitReply(reply, "spawn", timeout)

  override def shutdown(): Long =
    try
      // Stops the workers first: whatever is left in their mailboxes has then been published as dead letters. The
      // counter reads its messages in order, so that its reply covers all of them.
      Await.result(gracefulStop(guardian, timeout), timeout)
      val reply = replies[Long]()
      deadLetters.tell(ReadUndelivered(reply), ActorRef.noSender)
      awaitReply(reply, "shutdown", timeout)
    finally Await.result(system.terminate(), timeout): Unit

private object ClassicBackend:
  private val config = ConfigFactory
    .parseString("""
      pekko.loglevel = OFF
      pekko.stdout-loglevel = OFF
      pekko.log-dead-letters = off
      pekko.actor.default-dispatcher {
        executor = fork-join-executor
        fork-join-executor { parallelism-min = 1, parallelism-max = 1 }
        throughput = 5
      }
    """)
    .withFallback(ConfigFactory.load())
