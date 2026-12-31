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

-- K-24. Non-leave KIP-848 heartbeats with a known coordinator. The wait is the sampled,
-- nonnegative backoff. A send starts the interval; only a changed interval restarts it.
structure Beat where
  interval : Nat
  due : Nat
  pending : Bool

def sentBeat (s : Beat) (now : Nat) : Beat := ⟨s.interval, now + s.interval, true⟩

def answeredBeat (s : Beat) (now interval wait : Nat) : Beat :=
  let due := if interval = s.interval then s.due else now + interval
  ⟨interval, max due (now + wait), false⟩

def failedBeat (s : Beat) (now wait : Nat) : Beat := ⟨s.interval, now + wait, false⟩

def mayBeat (s : Beat) (now : Nat) (urgent : Bool) : Bool :=
  !s.pending && (urgent || decide (s.due ≤ now))

theorem heartbeat_after_reply (s : Beat) (sent reply interval wait now : Nat) :
    mayBeat (answeredBeat (sentBeat s sent) reply interval wait) now false = true ↔
      (if interval = s.interval then sent else reply) + interval ≤ now ∧ reply + wait ≤ now := by
  by_cases h : interval = s.interval <;> simp [mayBeat, answeredBeat, sentBeat, h] <;> omega

theorem heartbeat_after_failure (s : Beat) (sent reply wait now : Nat) :
    mayBeat (failedBeat (sentBeat s sent) reply wait) now false = true ↔ reply + wait ≤ now := by
  simp [mayBeat, failedBeat]
  exact decide_eq_true_iff

theorem urgent_waits_only_for_flight (s : Beat) (now : Nat) :
    mayBeat s now true = true ↔ s.pending = false := by
  simp [mayBeat]

-- A local refusal replaces both network hops. Earlier replies can only delay it.
def refusedAt (sent previous hop : Nat) : Nat := max previous (sent + hop + hop)

theorem refusals_advance_time (sent previous hop : Nat) (positive : 0 < hop) :
    sent < refusedAt sent previous hop := by
  unfold refusedAt
  omega

-- KIP-1092 with a known coordinator and a member still in the group.
inductive CloseMode where
  | normal | leave | remain
  deriving DecidableEq

inductive Goodbye where
  | wait | finish | send (epoch : Int)

def closingBeat (mode : CloseMode) (fixedMember pending expired : Bool) : Goodbye :=
  if fixedMember && mode != .leave then .send (-2)
  else if mode == .remain && pending then if expired then .finish else .wait
  else .send (-1)

theorem remain_waits_for_flight :
    closingBeat .remain false true false = .wait ∧
    closingBeat .remain false false false = .send (-1) ∧
    closingBeat .remain false true true = .finish := ⟨rfl, rfl, rfl⟩

theorem static_leave_epoch (pending expired : Bool) :
    closingBeat .normal true pending expired = .send (-2) ∧
    closingBeat .remain true pending expired = .send (-2) ∧
    closingBeat .leave true pending expired = .send (-1) := by
  cases pending <;> exact ⟨rfl, rfl, rfl⟩

end KStreams.ConsumerTimers
