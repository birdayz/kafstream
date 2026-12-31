/-! Request accounting under the connection's state lock. Physically receiving a request from
its channel does not yet move it from the queued count to the sent count. -/
namespace KStreams.ConnectionClose

inductive State where
  | open (queued sent : Nat)
  | closed

def pending : State → Nat
  | .open queued sent => queued + sent
  | .closed => 0

def close (_ : State) : State := .closed

def prepareWrite (state : State) : State × Bool :=
  match state with
  | .open (queued + 1) sent => (.open queued (sent + 1), true)
  | state => (state, false)

theorem close_clears_pending (state : State) : pending (close state) = 0 := rfl

theorem closing_wins_writer_race (state : State) :
    prepareWrite (close state) = (close (prepareWrite state).1, false) := rfl

-- Only external handles count. The task must not count itself or its pending senders.
def release (remaining : Nat) (state : State) : State :=
  match remaining with
  | 0 => close state
  | _ + 1 => state

theorem reply_keeps_socket (more : Nat) (state : State) :
    release (more + 1) state = state := rfl

theorem no_owner_closes_socket (state : State) :
    release 0 state = .closed ∧ pending (release 0 state) = 0 := ⟨rfl, rfl⟩

end KStreams.ConnectionClose
