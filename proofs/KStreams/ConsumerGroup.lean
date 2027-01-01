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

-- Metadata is indexed by name; the heartbeat grants partitions by topic ID.
def initialTopics (wanted : List Nat) (cache : List (Nat × Nat)) :=
  cache.filter (fun entry => entry.1 ∈ wanted)

theorem initial_snapshot_resolves_cached_grants (wanted : List Nat) (cache : List (Nat × Nat))
    (id : Nat) :
    id ∈ (initialTopics wanted cache).map Prod.snd ↔
      ∃ name ∈ wanted, (name, id) ∈ cache := by
  simp [initialTopics, List.mem_map, and_comm]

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

-- K-27: after its first sync a static member that has come back looks for partitions that nobody will ask for.
def stranded (mine assigned claimed : List Nat) : List Nat :=
  mine.filter fun p => !assigned.contains p && !claimed.contains p

theorem forgotten_partition_is_found (mine assigned claimed : List Nat) (p : Nat)
    (subscribed : p ∈ mine) (unowned : p ∉ assigned) (unclaimed : p ∉ claimed) :
    p ∈ stranded mine assigned claimed := by
  simp [stranded, subscribed, unowned, unclaimed]

theorem handoff_is_left_alone (mine assigned claimed : List Nat) (p : Nat) (claim : p ∈ claimed) :
    p ∉ stranded mine assigned claimed := by
  simp [stranded, claim]

theorem complete_assignment_needs_nothing (mine assigned claimed : List Nat)
    (complete : ∀ p ∈ mine, p ∈ assigned) : stranded mine assigned claimed = [] := by
  simp only [stranded, List.filter_eq_nil_iff]
  intro p subscribed
  simp [complete p subscribed]

-- The states of that look. Only a join without a member ID begins it.
inductive Look where
  | done
  | ask
  | asked (sent : Nat)
  | taken (generation : Nat)
  deriving DecidableEq

def answered (look : Look) (current : Nat) (stable : Bool) : Look :=
  match look with
  | .asked sent => if sent = current then (if stable then .taken sent else .done) else .ask
  | other => other

-- The second value says whether the member asks to join again.
def looked (look : Look) (current : Nat) (forgotten complete : Bool) : Look × Bool :=
  match look with
  | .taken generation =>
    if generation = current then
      if forgotten then (.done, true) else if complete then (.done, false) else (look, false)
    else (.ask, false)
  | other => (other, false)

theorem a_rejoin_ends_the_look (look : Look) (current : Nat) (forgotten complete : Bool)
    (again : (looked look current forgotten complete).2 = true) :
    (looked look current forgotten complete).1 = .done := by
  cases look with
  | taken generation =>
    simp only [looked] at again ⊢
    split at again
    · split at again
      · simp [*]
      · split at again <;> simp at again
    · simp at again
  | _ => simp [looked] at again

theorem done_stays_done (current : Nat) (stable forgotten complete : Bool) :
    looked .done current forgotten complete = (.done, false) ∧ answered .done current stable = .done :=
  ⟨rfl, rfl⟩

theorem an_old_answer_asks_again (sent current : Nat) (stable : Bool) (old : sent ≠ current) :
    answered (.asked sent) current stable = .ask := by
  simp [answered, old]

theorem an_old_snapshot_is_not_used (generation current : Nat) (forgotten complete : Bool)
    (old : generation ≠ current) :
    looked (.taken generation) current forgotten complete = (.ask, false) := by
  simp [looked, old]

end KStreams.ConsumerGroup
