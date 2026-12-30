namespace KStreams.KafkaVersions

inductive Action where
  | dispatch
  | close
  | replyV0
  deriving DecidableEq

def route (advertised apiVersions : Bool) : Action :=
  if advertised then .dispatch else if apiVersions then .replyV0 else .close

theorem unsupported_never_dispatches (apiVersions : Bool) :
    route false apiVersions ≠ .dispatch := by
  cases apiVersions <;> decide

theorem fallback_does_not_close : route false true = .replyV0 := rfl

-- A response starts a mute window. Only requests at or past its end can reach version dispatch.
def next (now mutedUntil : Nat) (advertised apiVersions : Bool) : Option Action :=
  if now < mutedUntil then none else some (route advertised apiVersions)

theorem muted_never_dispatches (now mutedUntil : Nat) (beforeEnd : now < mutedUntil)
    (advertised apiVersions : Bool) :
    next now mutedUntil advertised apiVersions = none := by
  simp [next, beforeEnd]

end KStreams.KafkaVersions
