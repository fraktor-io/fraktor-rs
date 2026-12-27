/-
What the log tells of the size of a sent message (#3248), translated from
`crates/remote/kernel/specs/interface/logging_remote_instrument_contract.qnt`. Its source is Pekko
v2.0.0, `remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:109-187`.
The threshold is a parameter here, and the sizes are all integers.
-/

namespace LoggingRemoteInstrument.Spec

/-- `Entry` of the contract (`RemoteInstrument.scala:146-152`). -/
inductive Entry where
  | silent
  | payloadSize
  | newMaximumPayloadSize
  deriving DecidableEq, Repr

/-- The smallest and the largest `Int` of Scala. -/
def intMin : Int := -2147483648

@[inherit_doc intMin]
def intMax : Int := 2147483647

/-- `maximumAfter` of the contract: `(size * 1.1).toInt` (`RemoteInstrument.scala:141-142`). `toInt`
cuts the fraction off towards zero and stops at the ends of `Int`. -/
def maximumAfter (size : Int) : Int :=
  max intMin (min intMax ((size * 11).tdiv 10))

/-- `entryFor` of the contract (`RemoteInstrument.scala:135-155`). -/
def entryFor (threshold : Int) (before : Option Int) (size : Int) : Entry :=
  if size < threshold then .silent
  else match before with
    | none => .payloadSize
    | some maximum => if size > maximum then .newMaximumPayloadSize else .silent

/-- The maximum that the instrument keeps for the class, as `told` of the contract sets it. -/
def maximumThen (before : Option Int) (size : Int) : Entry → Option Int
  | .silent => before
  | _ => some (maximumAfter size)

end LoggingRemoteInstrument.Spec
