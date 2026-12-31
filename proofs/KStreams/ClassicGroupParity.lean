namespace ClassicGroupParity

inductive Reply where
  | ok | invalidGroup | invalidSession | notCoordinator | unknownMember | inconsistent
  | needsMemberId | fenced | illegalGeneration
  deriving DecidableEq

/-- The coordinator may have handed out an ID without making it an active member. -/
inductive IdState where
  | absent | announced | active
  deriving DecidableEq

def admit (validGroup validTimeout here groupExists hasId compatible modernDynamic : Bool)
    (id : IdState) : Reply × IdState :=
  if !validGroup then (.invalidGroup, id)
  else if !validTimeout then (.invalidSession, id)
  else if !here then (.notCoordinator, id)
  else if !groupExists && hasId then (.unknownMember, id)
  else if !compatible then (.inconsistent, id)
  else if !hasId && modernDynamic then (.needsMemberId, .announced)
  else if hasId && id == .absent then (.unknownMember, id)
  else (.ok, .active)

theorem invalidTimeoutDoesNotChangeId (h g c n d : Bool) (id : IdState) :
    admit true false h g c n d id = (.invalidSession, id) := rfl

def sessionAllowed (minimum millis : Nat) : Bool :=
  decide (minimum ≤ millis) && decide (millis ≤ 1800000)

theorem below_minimum_preserves_member (minimum millis : Nat) (h : millis < minimum)
    (here existsAlready compatible modern : Bool) (id : IdState) :
    admit true (sessionAllowed minimum millis) here existsAlready true compatible modern id =
      (.invalidSession, id) := by
  simp [sessionAllowed, Nat.not_le.mpr h, invalidTimeoutDoesNotChangeId]

/-- The coordinator sets a deadline even when the join predates the rebalance field. -/
def syncDeadline (now version session rebalance : Nat) : Nat :=
  now + (if version = 0 then session else rebalance)

theorem v0_can_sync_until_session_deadline (now elapsed session missing : Nat) :
    now + elapsed < syncDeadline now 0 session missing ↔ elapsed < session := by
  simp [syncDeadline]

theorem later_joins_use_rebalance_timeout (now version session rebalance : Nat) :
    syncDeadline now (version + 1) session rebalance = now + rebalance := by
  simp [syncDeadline]

theorem incompatibleDoesNotAnnounce (h d : Bool) (id : IdState) :
    admit true true true true h false d id = (.inconsistent, id) := by cases h <;> rfl

theorem nonexistentChecksIdentityBeforeProtocols (p d : Bool) :
    admit true true true false true p d .absent = (.unknownMember, .absent) := rfl

theorem anAnnouncementNeedsASecondJoin :
    admit true true true false false true true .absent = (.needsMemberId, .announced) ∧
    admit true true true true true true true .announced = (.ok, .active) := ⟨rfl, rfl⟩

inductive Instance where
  | notSupplied | unknown | mappedHere | mappedElsewhere

def credentials (id : IdState) (provided : Instance) : Reply :=
  match provided with
  | .unknown => .unknownMember
  | .mappedElsewhere => .fenced
  | _ => if id == .active then .ok else .unknownMember

theorem unknownInstanceCannotUseActiveId :
    credentials .active .unknown = .unknownMember := rfl

theorem wrongStaticIdIsFenced (id : IdState) :
    credentials id .mappedElsewhere = .fenced := rfl

def sync (mandatoryPresent here generation protocol : Bool) (id : IdState)
    (staticResult : Reply) : Reply :=
  if !mandatoryPresent then .inconsistent
  else if !here then .notCoordinator
  else if staticResult != .ok then staticResult
  else if id != .active then .unknownMember
  else if !generation then .illegalGeneration
  else if !protocol then .inconsistent
  else .ok

theorem incompleteSyncChecksNoMembership (h g p : Bool) (id : IdState) (r : Reply) :
    sync false h g p id r = .inconsistent := rfl

theorem announcementCannotSync (g p : Bool) :
    sync true true g p .announced .ok = .unknownMember := rfl

theorem fencedStaticCannotSync (g p : Bool) :
    sync true true g p .active .fenced = .fenced := rfl

def leave (hasIdentity : Bool) (id : IdState) : Reply × IdState :=
  if !hasIdentity || id == .absent then (.unknownMember, id) else (.ok, .absent)

def packLeave (batched : Bool) (results : List Reply) : Reply × List Reply :=
  if batched then (.ok, results) else (results.headD .ok, [])

theorem promotesOnlyForOldLeave (r : Reply) :
    packLeave false [r] = (r, []) ∧ packLeave true [r] = (.ok, [r]) := ⟨rfl, rfl⟩

theorem pendingCanLeaveWithoutActivating : leave true .announced = (.ok, .absent) := rfl

theorem leavingTwiceDoesNotSucceed (s : IdState) :
    leave true (leave true s).2 = (.unknownMember, .absent) := by cases s <;> rfl

/-- The member ID, not the static instance, is used to remove the old membership. -/
def leaveExact (here : Bool) (old : Nat) (active : Option Nat) : Reply × Option Nat :=
  if !here then (.notCoordinator, active)
  else if active = some old then (.ok, none) else (.unknownMember, active)

theorem lateLeaveKeepsReplacement (here : Bool) (old new : Nat) (h : new ≠ old) :
    (leaveExact here old (some new)).2 = some new := by
  cases here <;> simp [leaveExact, h]

theorem confirmedLeaveExcludesOldMember (here : Bool) (old : Nat) (active : Option Nat)
    (h : (leaveExact here old active).1 = .ok ∨ (leaveExact here old active).1 = .unknownMember) :
    (leaveExact here old active).2 ≠ some old := by
  cases here with
  | false => simp [leaveExact] at h
  | true => by_cases same : active = some old <;> simp [leaveExact, same]

def vote (supportsAll : Nat → Bool) (choices : List Nat) : Option Nat :=
  choices.find? supportsAll

theorem aVoteIsForACommonProtocol (f : Nat → Bool) (l : List Nat) (p : Nat)
    (h : vote f l = some p) : f p = true := by
  induction l with
  | nil => simp [vote] at h
  | cons q qs ih =>
    by_cases fq : f q
    · simp [vote, List.find?, fq] at h
      simpa [← h] using fq
    · simp [vote, List.find?, fq] at h
      exact ih h

inductive RebalancePhase where
  | joining | syncing | empty
  deriving DecidableEq

structure Rebalance where
  generation : Nat
  pending : Nat
  remaining : List Bool
  phase : RebalancePhase

def completeAfterLeave (s : Rebalance) : Rebalance :=
  if s.pending == 0 && s.remaining.all id then
    { s with generation := s.generation + 1,
             phase := if s.remaining.isEmpty then .empty else .syncing }
  else s

theorem last_leave_is_empty_before_next_request (generation : Nat) :
    completeAfterLeave ⟨generation, 0, [], .joining⟩ =
      ⟨generation + 1, 0, [], .empty⟩ := rfl

theorem pending_announcement_delays_completion (generation n : Nat) (members : List Bool) :
    completeAfterLeave ⟨generation, n + 1, members, .joining⟩ =
      ⟨generation, n + 1, members, .joining⟩ := by
  simp [completeAfterLeave]

def confirmRotationLeave (planned graceful staticMember denied empty : Bool) : Bool :=
  planned && graceful && staticMember && denied && empty

theorem ungraceful_drop_does_not_confirm_leave (planned staticMember denied empty : Bool) :
    confirmRotationLeave planned false staticMember denied empty = false := by
  cases planned <;> rfl

def confirmOnRestart (planned graceful staticMember denied empty : Bool) : Bool :=
  planned && !graceful && staticMember && denied && empty

theorem recover_only_at_one_end_of_a_rotation (p g s d e : Bool) :
    let close := confirmRotationLeave p g s d e
    let restart := confirmOnRestart p g s d e
    (close || restart) = (p && s && d && e) ∧ (close && restart) = false := by
  cases p <;> cases g <;> cases s <;> cases d <;> cases e <;> exact ⟨rfl, rfl⟩

/-- The coordinator can validate writes against a group before its first snapshot. -/
inductive Catalog where
  | absent | live | published
  deriving DecidableEq

def Catalog.register : Catalog → Catalog
  | .absent => .live
  | g => g

def Catalog.snapshot (g : Catalog) (shard written : Nat) : Catalog :=
  match g with
  | .live => if shard = written then .published else .live
  | _ => g

def manualCommit (g : Catalog) (shard : Nat) (anyAccepted : Bool) : Catalog :=
  if anyAccepted then g.register.snapshot shard shard else g.register

theorem rejected_commit_is_live_but_unlisted (shard : Nat) :
    let g := manualCommit .absent shard false
    g ≠ .absent ∧ g ≠ .published := by simp [manualCommit, Catalog.register]

theorem only_its_shard_can_publish (shard written : Nat) :
    (Catalog.live.snapshot shard written = .published) ↔ shard = written := by
  by_cases same : shard = written <;> simp [Catalog.snapshot, same]

theorem deleted_group_stays_absent (shard written : Nat) :
    Catalog.absent.snapshot shard written = .absent := rfl

def queueCreation (pending : Option Nat) (now : Nat) : Option Nat :=
  pending.or (some (now + 5))

def publishedAt (pending : Option Nat) (now : Nat) : Bool :=
  pending.any (fun deadline => decide (deadline ≤ now))

theorem join_visibility_boundary (now elapsed : Nat) :
    publishedAt (queueCreation none now) (now + elapsed) = true ↔ 5 ≤ elapsed := by
  simp [publishedAt, queueCreation]

theorem join_does_not_extend_linger (first next : Nat) :
    queueCreation (queueCreation none first) next = some (first + 5) := rfl

structure WaitingJoin where
  member : Nat
  request : Nat

/-- Updating the same member supersedes its callback. Replacing the member fences it. -/
def replaceJoin (old next : WaitingJoin) : Option (Nat × Nat) × WaitingJoin :=
  (if old.member = next.member then none else some (old.request, old.member), next)

theorem new_join_owns_reply (member old next : Nat) (different : old ≠ next) :
    let (fenced, waiting) := replaceJoin ⟨member, old⟩ ⟨member, next⟩
    fenced = none ∧ waiting.request = next ∧ waiting.request ≠ old := by
  simp [replaceJoin, Ne.symm different]

theorem static_replacement_fences_old_join (old next : WaitingJoin) (h : old.member ≠ next.member) :
    replaceJoin old next = (some (old.request, old.member), next) := by
  simp [replaceJoin, h]

-- A muted broker waits for EOF. A relay that waits for a reply first would keep both ends alive.
inductive RelayStep where
  | send | closeWrite | readReply

def relayLate (expectsReply : Bool) : List RelayStep :=
  [.send, .closeWrite] ++ if expectsReply then [.readReply] else []

theorem late_join_cannot_block_close (before after : List RelayStep)
    (reading : relayLate true = before ++ .readReply :: after) :
    RelayStep.closeWrite ∈ before := by
  match before with
  | [] | [_] => simp [relayLate] at reading
  | a :: b :: rest =>
    simp [relayLate] at reading
    simp [← reading.2.1]

end ClassicGroupParity
