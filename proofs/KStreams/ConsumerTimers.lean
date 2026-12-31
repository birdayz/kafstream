namespace KStreams.ConsumerTimers

structure IntervalCommit where
  due : Nat
  pending : Bool

def pollCommit (s : IntervalCommit) (now interval : Nat) : IntervalCommit :=
  if s.pending || decide (now < s.due) then s else ⟨now + interval, true⟩

def commitFinished (s : IntervalCommit) : IntervalCommit :=
  { s with pending := false }

theorem pending_preserves_due (s : IntervalCommit) (now interval : Nat) (h : s.pending = true) :
    pollCommit s now interval = s := by
  simp [pollCommit, h]

theorem overdue_after_reply (s : IntervalCommit) (now interval : Nat) (h : s.due ≤ now) :
    pollCommit (commitFinished s) now interval = ⟨now + interval, true⟩ := by
  simp [pollCommit, commitFinished, Nat.not_lt.mpr h]

inductive Coordinator where
  | unknown (notBefore : Nat)
  | looking
  | known (notBefore : Nat)

def found (now backoff : Nat) : Coordinator := .known (now + backoff)

def lost : Coordinator → Coordinator
  | .known notBefore => .unknown notBefore
  | s => s

def mayDiscover (s : Coordinator) (now : Nat) : Bool :=
  match s with
  | .unknown notBefore => decide (notBefore ≤ now)
  | _ => false

theorem no_early_rediscovery (foundAt backoff now : Nat) (h : now < foundAt + backoff) :
    mayDiscover (lost (found foundAt backoff)) now = false := by
  simp [mayDiscover, lost, found, Nat.not_le.mpr h]

theorem rediscovery_when_due (foundAt backoff now : Nat) (h : foundAt + backoff ≤ now) :
    mayDiscover (lost (found foundAt backoff)) now = true := by
  simp [mayDiscover, lost, found, h]

-- K-15. Lookup retries precede the request; they are not retries of a heartbeat or a leave.
structure GroupRequest where
  member : Nat
  attempts : Nat
  coordinator : Coordinator

def failedLookup (request : GroupRequest) (now backoff : Nat) : GroupRequest :=
  { request with coordinator := .unknown (now + backoff) }

theorem lookup_retries_keep_request (request : GroupRequest) (waits : List (Nat × Nat)) :
    let next := waits.foldl (fun r t => failedLookup r t.1 t.2) request
    (next.member, next.attempts) = (request.member, request.attempts) := by
  induction waits generalizing request with
  | nil => rfl
  | cons t rest ih => exact ih (failedLookup request t.1 t.2)

-- K-24. Between JoinGroup and SyncGroup a leader can be waiting on metadata alone.
inductive JoinStep where
  | idle | joining | assigning | syncing | stable
  deriving DecidableEq

def heartbeatEnabled : JoinStep → Bool
  | .syncing | .stable => true
  | _ => false

theorem leader_waits_until_sync :
    heartbeatEnabled .assigning = false ∧ heartbeatEnabled .syncing = true := ⟨rfl, rfl⟩

def resetJoin : JoinStep → JoinStep
  | .assigning | .stable => .idle
  | step => step

theorem reset_only_waits_for_a_reply (step : JoinStep) :
    resetJoin step ≠ .idle ↔ step = .joining ∨ step = .syncing := by
  cases step <;> decide

-- A local refusal replaces both network hops. Earlier replies can only delay it.
def refusedAt (sent previous hop : Nat) : Nat := max previous (sent + hop + hop)

theorem refusals_advance_time (sent previous hop : Nat) (positive : 0 < hop) :
    sent < refusedAt sent previous hop := by
  unfold refusedAt
  omega

end KStreams.ConsumerTimers
