/-! The lifetime of one pooled Kafka producer lane. The slot's opening token is represented
by a generation. -/
namespace KStreams.ProducerLanes

structure Lane where
  users : Nat
  generation : Nat
  connected : Bool

def release (lane : Lane) : Lane :=
  if lane.users ≤ 1 then ⟨0, lane.generation + 1, false⟩
  else {lane with users := lane.users - 1}

def acquire (lane : Lane) : Lane :=
  {lane with users := lane.users + 1}

def install (lane : Lane) (generation : Nat) : Lane :=
  if lane.generation = generation ∧ lane.users > 0 then {lane with connected := true}
  else lane

theorem shared_release_keeps_connection (lane : Lane) (shared : lane.users > 1) :
    (release lane).connected = lane.connected := by
  rw [release, ite_eq_right (Nat.not_le_of_gt shared)]

theorem last_release_closes_connection (lane : Lane) (last : lane.users = 1) :
    (release lane).connected = false := by
  cases lane with
  | mk users generation connected =>
    change users = 1 at last
    subst users
    rfl

theorem released_dial_cannot_install (lane : Lane) (last : lane.users = 1) :
    install (acquire (release lane)) lane.generation = acquire (release lane) := by
  cases lane with
  | mk users generation connected =>
    change users = 1 at last
    subst users
    unfold install
    rw [ite_eq_right]
    intro h
    exact Nat.succ_ne_self generation h.1

end KStreams.ProducerLanes
