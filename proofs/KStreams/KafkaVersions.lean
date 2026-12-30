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

inductive Login where
  | handshake
  | token
  | ready (expires : Option Nat)
  | closed

def startLogin : Login → Login
  | .handshake => .token
  | state => state

def submitToken (valid : Bool) (expires : Option Nat) : Login → Login
  | .token => if valid then .ready expires else .closed
  | state => state

def application (now : Nat) : Login → Bool
  | .ready none => true
  | .ready (some endAt) => decide (now < endAt)
  | _ => false

theorem no_application_before_login (now : Nat) (expires : Option Nat) :
    application now (startLogin .handshake) = false ∧
    application now (submitToken false expires (startLogin .handshake)) = false :=
  ⟨rfl, rfl⟩

theorem login_expires (now expires : Nat) (expired : ¬ now < expires) :
    application now (submitToken true (some expires) (startLogin .handshake)) = false :=
  decide_eq_false expired

end KStreams.KafkaVersions
