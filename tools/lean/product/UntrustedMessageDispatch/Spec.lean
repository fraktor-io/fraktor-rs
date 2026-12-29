/-
Where a message from another system goes and what the log tells of it (#457), translated from
`crates/remote/kernel/specs/interface/untrusted_message_dispatch_contract.qnt`. Its source is Pekko
v2.0.0, `remote/src/main/scala/org/apache/pekko/remote/artery/MessageDispatcher.scala:62-123`.
The contract has one trusted path and named actors. Here a selection says whether its path is trusted,
and a local recipient whether it is the root guardian.
-/

namespace UntrustedMessageDispatch.Spec

/-- `Config` of the contract (`MessageDispatcher.scala:37, 50`). -/
structure Config where
  untrusted : Bool
  logReceive : Bool
  debugEnabled : Bool

/-- `Recipient` of the contract (`MessageDispatcher.scala:62-116`). `unknown` is what no case before the
last one takes. -/
inductive Recipient where
  | remoteDaemon
  | localActor (isRootGuardian : Bool)
  | remoteActor
  | unknown

/-- `Message` of the contract (`MessageDispatcher.scala:80-103`). -/
inductive Message where
  | ordinary
  | harmful
  | systemMessage
  | selection (trusted harmful : Bool)

/-- Who gets the message, as `Delivery` of the contract (`MessageDispatcher.scala:74-114`). -/
inductive Delivery where
  | notDelivered
  | toDaemon
  | selected
  | systemMessageSent
  | told
  deriving DecidableEq

/-- `LogEntry` of the contract (`MessageDispatcher.scala:66-121`), without the texts: an entry of a
received message, the security entry of a drop, and the error of an unknown recipient. -/
inductive LogEntry where
  | received
  | dropped
  | unknownRecipient
  deriving DecidableEq

/-- `Response` of the contract. -/
structure Response where
  delivery : Delivery
  log : List LogEntry

/-- `received` of the contract (`MessageDispatcher.scala:69, 78, 107`). -/
def received (config : Config) : List LogEntry :=
  if config.logReceive && config.debugEnabled then [.received] else []

/-- `dropped` of the contract (`MessageDispatcher.scala:66, 85, 95`). -/
def dropped (config : Config) : List LogEntry :=
  if config.debugEnabled then [.dropped] else []

/-- `handledLocally` of the contract (`MessageDispatcher.scala:80-104`). -/
def handledLocally (config : Config) (isRootGuardian : Bool) : Message → Response
  | .selection trusted harmful =>
    if config.untrusted && (!trusted || harmful || !isRootGuardian) then
      ⟨.notDelivered, dropped config⟩
    else ⟨.selected, []⟩
  | .harmful => if config.untrusted then ⟨.notDelivered, dropped config⟩ else ⟨.told, []⟩
  | .systemMessage =>
    if config.untrusted then ⟨.notDelivered, dropped config⟩ else ⟨.systemMessageSent, []⟩
  | .ordinary => ⟨.told, []⟩

/-- `respond` of the contract (`MessageDispatcher.scala:62-123`). -/
def respond (config : Config) (recipient : Recipient) (message : Message) : Response :=
  match recipient with
  | .remoteDaemon =>
    if config.untrusted then ⟨.notDelivered, dropped config⟩ else ⟨.toDaemon, received config⟩
  | .localActor isRootGuardian =>
    let response := handledLocally config isRootGuardian message
    ⟨response.delivery, received config ++ response.log⟩
  | .remoteActor =>
    if config.untrusted then ⟨.notDelivered, [.unknownRecipient]⟩ else ⟨.told, received config⟩
  | .unknown => ⟨.notDelivered, [.unknownRecipient]⟩

end UntrustedMessageDispatch.Spec
