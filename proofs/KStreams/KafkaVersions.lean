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

end KStreams.KafkaVersions
