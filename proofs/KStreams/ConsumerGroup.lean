namespace KStreams.ConsumerGroup

-- The ownership state of one partition. Being asked to revoke it or parking a
-- member does not make the partition available to another member.
inductive Holding where
  | free
  | assigned (member : Nat)
  | revoking (member : Nat)
  | parked (member : Nat)
  deriving DecidableEq

def grant (s : Holding) (member : Nat) : Holding :=
  match s with
  | .free => .assigned member
  | _ => s

def beginRevoke (s : Holding) : Holding :=
  match s with
  | .assigned member => .revoking member
  | _ => s

def acknowledge (s : Holding) (member : Nat) (owned : Option Bool) : Holding :=
  if s = .revoking member ∧ owned = some false then .free else s

def park (s : Holding) (member : Nat) : Holding :=
  if s = .assigned member then .parked member else s

def replace (s : Holding) (old new : Nat) : Holding :=
  if s = .parked old then .assigned new else s

theorem no_grant_during_revocation (old new : Nat) :
    grant (beginRevoke (.assigned old)) new = .revoking old := rfl

theorem no_grant_without_explicit_ack (old new : Nat) (owned : Option Bool)
    (noAck : owned ≠ some false) :
    grant (acknowledge (.revoking old) old owned) new = .revoking old := by
  simp [acknowledge, noAck, grant]

theorem can_grant_after_ack (old new : Nat) :
    grant (acknowledge (.revoking old) old (some false)) new = .assigned new := by
  simp [acknowledge, grant]

theorem static_replacement_keeps_reservation (old new third : Nat) :
    grant (replace (grant (park (.assigned old) old) third) old new) third = .assigned new := by
  simp [park, grant, replace]

structure Epochs where
  current : Int
  previous : Int

def mayHeartbeat (e : Epochs) (requested : Int) (ownedSubset : Bool) : Prop :=
  requested = e.current ∨ (requested < e.current ∧ requested = e.previous ∧ ownedSubset = true)

def reconcileEpoch (e : Epochs) (target : Int) : Epochs := ⟨target, e.current⟩

theorem reconciliation_fences_an_old_join (e : Epochs) (positive : 0 < e.current) :
    ¬ mayHeartbeat (reconcileEpoch e e.current) 0 true := by
  simp [mayHeartbeat, reconcileEpoch, Int.ne_of_lt positive]

-- Advancing the commit epoch does not retag an outstanding callback.
structure Grant where
  origin : Int
  committing : Int

def heartbeat (g : Grant) (epoch : Int) : Grant := { g with committing := epoch }

theorem heartbeat_keeps_origin (g : Grant) (next : Int) :
    (heartbeat g next).origin = g.origin := rfl

def missingGrant (stable sameMember sameEpoch : Bool) (localParts brokerParts : List Nat) : Prop :=
  stable ∧ sameMember ∧ sameEpoch ∧ ∃ p ∈ brokerParts, p ∉ localParts

theorem agreement_prevents_replacement (stable sameMember sameEpoch : Bool) (parts : List Nat) :
    ¬ missingGrant stable sameMember sameEpoch parts parts := by
  simp [missingGrant]

def mayCommit (e : Epochs) (requested : Int) : Prop := requested = e.current

theorem heartbeat_recovery_does_not_allow_stale_commit (e : Epochs)
    (older : e.previous < e.current) :
    mayHeartbeat e e.previous true ∧ ¬ mayCommit e e.previous := by
  refine ⟨Or.inr ⟨older, rfl, rfl⟩, ?_⟩
  intro same
  exact Int.lt_irrefl e.current (same ▸ older)

-- A subscribed transaction must not use the anonymous (-1, empty member) route
-- reserved for applications that assign partitions themselves.
def groupOffsetRequest (epoch : Int) (member : String) : Option (Int × String) :=
  if epoch > 0 ∧ member ≠ "" then some (epoch, member) else none

theorem no_anonymous_commit_after_loss (epoch : Int) (member : String)
    (lost : epoch ≤ 0 ∨ member = "") : groupOffsetRequest epoch member = none := by
  rcases lost with expired | empty
  · simp [groupOffsetRequest, Int.not_lt.mpr expired]
  · simp [groupOffsetRequest, empty]

inductive Protocol where
  | classic
  | consumer

def migrate (group : Protocol × List (Nat × Int)) (next : Protocol) : Protocol × List (Nat × Int) :=
  (next, group.2)

theorem switching_protocol_keeps_offsets (group : Protocol × List (Nat × Int)) (next : Protocol) :
    (migrate group next).2 = group.2 := rfl

-- K-27: a classic cooperative leader can see its own earlier JoinGroup in the
-- membership list. It must not ignore any claim when computing this assignment.
def staleClaim (assigning cooperative sameMember released : Bool)
    (sent : Nat) (echo : Option Nat) : Option Nat :=
  if assigning && cooperative && sameMember && released then
    echo.filter (· < sent)
  else none

structure SyncResult where
  assignment : List (Nat × Nat)
  lastStale : Option Nat
  rejoin : Bool

def synced (assignment : List (Nat × Nat)) (last current : Option Nat) : SyncResult :=
  ⟨assignment, current, current.isSome && current != last⟩

theorem repair_keeps_assignment (a : List (Nat × Nat)) (last current : Option Nat) :
    (synced a last current).assignment = a := rfl

theorem stale_release_refreshes (a : List (Nat × Nat)) (old sent : Nat) (h : old < sent) :
    (synced a none (staleClaim true true true true sent (some old))).rejoin = true := by
  simp [synced, staleClaim, Option.filter, h]

theorem same_echo_does_not_loop (a b : List (Nat × Nat)) (last current : Option Nat) :
    (synced b (synced a last current).lastStale current).rejoin = false := by
  simp [synced]

-- K-27: a topic-level stale-metadata error requires an answer to a new request
-- before the leader can use its snapshot, not an indefinitely healthy topic.
def assignmentRefresh (issued : Nat) (changed missing stale : Bool) : Nat :=
  if changed || missing || stale then issued + 1 else 0

def readyToAssign (afterRefresh answered : Nat) : Prop := afterRefresh ≤ answered

theorem stale_topic_needs_a_new_answer (issued answered : Nat) (changed missing : Bool)
    (old : answered ≤ issued) :
    ¬ readyToAssign (assignmentRefresh issued changed missing true) answered := by
  simp [assignmentRefresh, readyToAssign]
  omega

theorem the_new_answer_unblocks_assignment (issued : Nat) (changed missing stale : Bool) :
    readyToAssign (assignmentRefresh issued changed missing stale) (issued + 1) := by
  unfold assignmentRefresh readyToAssign
  split <;> omega

end KStreams.ConsumerGroup
