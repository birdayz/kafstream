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

-- Supported ranges are represented by their minima. Finalized levels are independent of them.
def features (version : Nat) (validName validRelease : Bool) (minima finalized : List Nat) :
    Option (List Nat × List Nat) :=
  if version < 3 then some ([], [])
  else if validName && validRelease then
    some (if version = 3 then minima.filter (· != 0) else minima, finalized)
  else none

theorem invalid_software_no_features (version : Nat) (modern : 3 ≤ version)
    (name release : Bool) (minima finalized : List Nat) :
    features version name release minima finalized = none ↔ name = false ∨ release = false := by
  cases name <;> cases release <;> simp [features, Nat.not_lt_of_le modern]

theorem v3_hides_zero_minimum (minima finalized : List Nat) :
    ∃ visible, features 3 true true minima finalized = some (visible, finalized) ∧
      (0 ∉ visible) ∧ (∀ n, n ∈ visible ↔ n ∈ minima ∧ n ≠ 0) ∧
      features 4 true true minima finalized = some (minima, finalized) := by
  exact ⟨minima.filter (· != 0), rfl, by simp, by simp, rfl⟩

-- Each attempt has a default destination. A requested broker overrides it even after failure.
def featureTargets (requested : Option Int) (defaults : List Int) : List Int :=
  defaults.map (fun broker => requested.getD broker)

theorem feature_target_stays_fixed (broker : Int) (defaults : List Int) :
    featureTargets (some broker) defaults = List.replicate defaults.length broker ∧
    featureTargets none defaults = defaults := by
  induction defaults with
  | nil => exact ⟨rfl, rfl⟩
  | cons head tail ih =>
    simp [featureTargets] at ih ⊢
    rw [ih, List.replicate_succ]

-- Unlike the initial probe, describeFeatures already knows the broker range.
theorem admin_feature_versions (lo hi : Nat) (common : lo ≤ min hi 5)
    (minima finalized : List Nat) :
    let version := min hi 5
    lo ≤ version ∧ version ≤ hi ∧ version ≤ 5 ∧
      (∀ w, lo ≤ w → w ≤ hi → w ≤ 5 → w ≤ version) ∧
      (version < 3 → features version true true minima finalized = some ([], [])) ∧
      (4 ≤ version → features version true true minima finalized = some (minima, finalized)) := by
  dsimp only
  refine ⟨common, Nat.min_le_left _ _, Nat.min_le_right _ _, ?_, ?_, ?_⟩
  · intros; omega
  · intro old; simp [features, old]
  · intro modern
    simp [features, show ¬ min hi 5 < 3 by omega, show min hi 5 ≠ 3 by omega]

-- The connection is not yet available to the caller waiting to send its own request.
inductive Probe where
  | ready
  | retry (version : Int)
  | disconnected
  deriving DecidableEq

def negotiate (version : Nat) (error : Option Nat) (maximum : Option Int) : Probe :=
  match error with
  | none => .ready
  | some code => if version > 0 ∧ code = 35 then .retry (maximum.getD 0) else .disconnected

theorem refusal_before_ready (version code : Nat) (maximum : Option Int) :
    negotiate version (some code) maximum ≠ .ready ∧
    (negotiate version (some code) maximum = .retry (maximum.getD 0) ↔ version > 0 ∧ code = 35) := by
  by_cases retry : version > 0 ∧ code = 35 <;> simp [negotiate, retry]

theorem zero_refusal_disconnects (code : Nat) (maximum : Option Int) :
    negotiate 0 (some code) maximum = .disconnected := by simp [negotiate]

-- Java keeps checking versions if it cannot build the internal request.
def wireRetry (probe : Probe) : Option Nat :=
  match probe with
  | .retry v => if 0 ≤ v ∧ v ≤ 5 then some v.toNat else none
  | _ => none

theorem unencodable_retry_stays_pending (v : Int) (outside : v < 0 ∨ 5 < v) :
    let next := negotiate 4 (some 35) (some v)
    next = .retry v ∧ wireRetry next = none := by
  have invalid : ¬ (0 ≤ v ∧ v ≤ 5) := by omega
  simp [negotiate, wireRetry, invalid]

-- The client can retry a probe immediately, but the next ordinary request
-- must respect both the original delay and any delay on the retry.
def writeAfter (probe : Bool) (now deadline : Nat) :=
  if probe then now else max now deadline

theorem probe_preserves_throttle (now first second : Nat) :
    writeAfter true now first = now ∧
    first ≤ writeAfter false now (max first second) ∧
    second ≤ writeAfter false now (max first second) := by
  simp [writeAfter]
  omega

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

-- A refused attempt can be a replacement for a connection which is still good.
def loginError (current : Login) (now retryAt : Nat) (refusal : Option String) : Option String :=
  if application now current then none else if now < retryAt then refusal else none

theorem refusal_only_during_backoff (current : Login) (now retryAt : Nat) (error : String) :
    loginError current now retryAt (some error) = some error ↔
      application now current = false ∧ now < retryAt := by
  cases h : application now current <;> by_cases t : now < retryAt <;> simp [loginError, h, t]

structure LeaderLog where
  epoch : Nat
  batches : List Nat

def elect (log : LeaderLog) (truncateTo : Option Nat) : LeaderLog :=
  ⟨log.epoch + 1, truncateTo.elim log.batches (fun atBatch => log.batches.take atBatch)⟩

theorem clean_election_keeps_log (log : LeaderLog) :
    (elect log none).batches = log.batches := rfl

theorem election_advances_epoch (log : LeaderLog) (atBatch : Option Nat) :
    log.epoch < (elect log atBatch).epoch := Nat.lt_succ_self _

def topicById (current requested : Nat) : Option Nat :=
  if current = requested then some current else none

theorem recreated_topic_rejects_old_id (current old : Nat) (fresh : current ≠ old) :
    topicById current old = none := by
  simp [topicById, fresh]

structure FetchSession where
  nextEpoch : Nat
  partitions : List Nat

def incremental (s : FetchSession) (epoch : Nat) (parts : List Nat) : FetchSession :=
  if epoch = s.nextEpoch then ⟨epoch + 1, parts⟩ else s

theorem stale_fetch_does_not_change_session (s : FetchSession) (epoch : Nat) (parts : List Nat)
    (wrong : epoch ≠ s.nextEpoch) : incremental s epoch parts = s := by
  simp [incremental, wrong]

structure LogRange where
  startOffset : Nat
  endOffset : Nat

def deleteRecords (r : LogRange) (offset : Nat) : LogRange :=
  ⟨max r.startOffset (min offset r.endOffset), r.endOffset⟩

theorem deleting_keeps_the_log_end (r : LogRange) (offset : Nat) :
    (deleteRecords r offset).endOffset = r.endOffset := rfl

structure OffsetWrite where
  order : Nat
  offset : Int

def marker (stored pending : OffsetWrite) : OffsetWrite :=
  if stored.order < pending.order then pending else stored

theorem late_marker_preserves_newer_offset (stored pending : OffsetWrite)
    (older : ¬ stored.order < pending.order) : marker stored pending = stored := by
  simp [marker, older]

theorem growing_partitions_keeps_the_prefix (old new : List Nat) :
    (old ++ new).take old.length = old := by
  simp

structure ProducerIdentity where
  id : Nat
  epoch : Nat
  deriving DecidableEq

def nextIdentity (old : ProducerIdentity) (rollover : Bool) : ProducerIdentity :=
  if rollover then ⟨old.id + 1, 0⟩ else ⟨old.id, old.epoch + 1⟩

theorem v2_changes_the_identity (old : ProducerIdentity) (rollover : Bool) :
    nextIdentity old rollover ≠ old := by
  intro same
  cases rollover
  · have epoch := congrArg ProducerIdentity.epoch same
    exact (Nat.ne_of_gt (Nat.lt_succ_self _)) epoch
  · have id := congrArg ProducerIdentity.id same
    exact (Nat.ne_of_gt (Nat.lt_succ_self _)) id

def retryEnd (prior current request : ProducerIdentity) : Option ProducerIdentity :=
  if request = prior then some current else none

theorem v2_retry_uses_the_same_identity (prior current : ProducerIdentity) :
    retryEnd prior current prior = some current := by
  simp [retryEnd]

inductive EndReply where
  | fenced | wrongId | invalid | concurrent | replay (current : ProducerIdentity) | abort

-- EndTxn with no open transaction. A pending completion takes precedence even over a new epoch.
def endWithoutOpen (prior current request : ProducerIdentity) (decision : Option Bool)
    (marking commit : Bool) : EndReply :=
  if marking then .concurrent
  else if request = prior then
    match decision with
    | none => .fenced
    | some decided => if decided != commit then .invalid else .replay current
  else if request = current then if commit then .invalid else .abort
  else if request.id != current.id then .wrongId else .fenced

theorem previous_epoch_cannot_reverse_a_decision (prior current : ProducerIdentity) (marking commit : Bool) :
    endWithoutOpen prior current prior (some commit) marking (!commit) =
      (if marking then .concurrent else .invalid) := by
  cases commit <;> simp [endWithoutOpen]

theorem previous_epoch_waits_for_markers (prior current : ProducerIdentity) (commit : Bool) :
    endWithoutOpen prior current prior (some commit) true commit = .concurrent ∧
    endWithoutOpen prior current prior (some commit) false commit = .replay current ∧
    endWithoutOpen prior current prior none false commit = .fenced := by
  simp [endWithoutOpen]

theorem next_abort_waits_for_markers (prior : ProducerIdentity) (rollover commit : Bool) :
    let next := nextIdentity prior rollover
    endWithoutOpen prior next next (some commit) true false = .concurrent ∧
    endWithoutOpen prior next next (some commit) false false = .abort := by
  simp [endWithoutOpen, v2_changes_the_identity]

def timestampLookup (entries : List (Nat × Nat)) (start time : Nat) : Option (Nat × Nat) :=
  entries.find? (fun row => decide (start ≤ row.1 ∧ time ≤ row.2))

theorem timestamp_lookup_respects_the_log_start (entries : List (Nat × Nat)) (start time : Nat)
    (row : Nat × Nat) (found : timestampLookup entries start time = some row) :
    start ≤ row.1 ∧ time ≤ row.2 :=
  of_decide_eq_true (List.find?_some (p := fun r : Nat × Nat => decide (start ≤ r.1 ∧ time ≤ r.2)) found)

inductive ProduceOutcome where
  | silent
  | close
  | reply
  deriving DecidableEq

def produceOutcome (unacknowledged failed : Bool) : ProduceOutcome :=
  if unacknowledged then (if failed then .close else .silent) else .reply

theorem unacknowledged_produce_never_replies (failed : Bool) :
    produceOutcome true failed ≠ .reply := by
  cases failed <;> decide

theorem failed_unacknowledged_produce_closes : produceOutcome true true = .close := rfl

-- A delayed write still reaches the broker after the client disconnects.
-- The relay decides whether to wait before it knows the result.
def waitForReply (unacknowledged : Bool) : Bool := !unacknowledged

theorem late_write_waits_only_for_a_reply (unacknowledged failed : Bool) :
    waitForReply unacknowledged = true ↔ produceOutcome unacknowledged failed = .reply := by
  cases unacknowledged <;> cases failed <;> decide

def createCatalog (catalog : List Nat) (id : Nat) (valid validateOnly : Bool) : List Nat :=
  if valid && !validateOnly then id :: catalog else catalog

theorem validate_only_does_not_create (catalog : List Nat) (id : Nat) (valid : Bool) :
    createCatalog catalog id valid true = catalog := by
  cases valid <;> rfl

structure ProducerEntry where
  epoch : Nat
  next : Nat
  deriving DecidableEq

def appendProducer (current : Option ProducerEntry) (epoch seq : Nat) (v2 : Bool) : Option ProducerEntry :=
  let admit := match current with
    | none => !v2 || seq == 0
    | some entry => if epoch == entry.epoch then seq == entry.next else epoch > entry.epoch && seq == 0
  if admit then some ⟨epoch, seq + 1⟩ else current

theorem rejected_append_keeps_producer_epoch (entry : ProducerEntry) (epoch seq : Nat) (v2 : Bool)
    (newer : entry.epoch < epoch) (notFirst : seq ≠ 0) :
    appendProducer (some entry) epoch seq v2 = some entry := by
  have different : epoch ≠ entry.epoch := Nat.ne_of_gt newer
  simp [appendProducer, different, notFirst]

def initializedProducer (epoch : Int) (next : Nat) : Option ProducerEntry :=
  if epoch == -1 then none else some ⟨epoch.toNat, next⟩

theorem sentinel_does_not_establish_a_sequence (next epoch seq : Nat) :
    appendProducer (initializedProducer (-1) next) epoch seq false = some ⟨epoch, seq + 1⟩ := rfl

inductive ProduceRefusal where
  | verification
  | acknowledgments
  | append
  deriving DecidableEq

def appendDecision (needsVerification verified validAcks : Bool) : ProduceRefusal :=
  if needsVerification && !verified then .verification
  else if !validAcks then .acknowledgments else .append

theorem verification_precedes_ack_validation (validAcks : Bool) :
    appendDecision true false validAcks = .verification := rfl

-- A dispatch consumes one attempt, independent of the number of keys in the batch.
def admitPartition (used : Nat → Nat) (scope retries : Nat) : Option (Nat → Nat) :=
  if used scope ≤ retries then
    some (fun s => if s = scope then used s + 1 else used s)
  else none

theorem partition_retry_budget (used : Nat → Nat) (scope retries : Nat) :
    (admitPartition used scope retries = none ↔ retries < used scope) ∧
    ∀ next, admitPartition used scope retries = some next →
      next scope = used scope + 1 ∧ next scope ≤ retries + 1 ∧
      ∀ s, s ≠ scope → next s = used s := by
  unfold admitPartition
  split <;> simp_all

-- Broker mapping after a retriable ListOffsets partition reply.
def listedRetry (broker : Nat) (code : Int) : Option Nat :=
  if code = 5 ∨ code = 6 then none else some broker

theorem listed_retry_keeps_broker (broker : Nat) (code : Int) :
    listedRetry broker code = some broker ↔ code ≠ 5 ∧ code ≠ 6 := by
  simp [listedRetry, not_or]

-- ListOffsets has one version for all partitions at this leader.
def timestampFloor (t : Int) : Nat :=
  if t = -6 then 11 else if t = -5 then 9 else if t = -4 then 8 else if t = -3 then 7 else 1

def listOffsetsFloor (isolation : Nat) : List Int → Nat
  | [] => isolation
  | t :: ts => max (timestampFloor t) (listOffsetsFloor isolation ts)

theorem list_offsets_fits (isolation version : Nat) (ts : List Int)
    (ok : listOffsetsFloor isolation ts ≤ version) :
    isolation ≤ version ∧ ∀ t ∈ ts, timestampFloor t ≤ version := by
  induction ts with
  | nil => exact ⟨ok, by simp⟩
  | cons t ts ih =>
    have bounds := Nat.max_le.mp ok
    have rest := ih bounds.2
    exact ⟨rest.1, by simpa using And.intro bounds.1 rest.2⟩

-- Topic IDs of each distinct name at submission. Zero means missing.
def txnOffsetMax (v2 : Bool) (ids : List Nat) : Nat :=
  if !v2 then 4 else if 0 ∈ ids ∨ ¬ids.Nodup then 5 else 6

theorem ids_for_every_topic (v2 : Bool) (ids : List Nat) :
    txnOffsetMax v2 ids = 6 ↔ v2 = true ∧ 0 ∉ ids ∧ ids.Nodup := by
  cases v2 <;> simp [txnOffsetMax]

-- Once the in-flight answer is handled, queued V2 offset calls precede EndTxn.
inductive Pending where
  | offsets | endTxn
  deriving DecidableEq

def abortQueue (calls : List Pending) := calls.filter (· != .offsets)

theorem abort_skips_offset_retries (n : Nat) (rest : List Pending) :
    abortQueue (List.replicate n .offsets ++ .endTxn :: rest) = .endTxn :: abortQueue rest := by
  simp [abortQueue]

-- A successful begin advances the producer-local transaction number.
def acceptOffsets (started current : Nat) (openGate : Bool) : Bool :=
  openGate && started == current

theorem offsets_stay_in_transaction (started current : Nat) (openGate : Bool)
    (accepted : acceptOffsets started current openGate = true) :
    openGate = true ∧ started = current := by
  simpa [acceptOffsets] using accepted

-- Kafka 4.4 InitProducerId: the stable client range starts at zero and ends before 2PC.
def initProducerVersion (lo hi : Nat) : Option Nat :=
  if lo ≤ min hi 5 then some (min hi 5) else none

theorem init_producer_newest_stable (lo hi : Nat) :
    match initProducerVersion lo hi with
    | none => ¬ ∃ v, lo ≤ v ∧ v ≤ hi ∧ v < 6
    | some v => lo ≤ v ∧ v ≤ hi ∧ v < 6 ∧ ∀ w, lo ≤ w → w ≤ hi → w < 6 → w ≤ v := by
  by_cases h : lo ≤ min hi 5 <;> simp only [initProducerVersion, h, ↓reduceIte]
  · exact ⟨trivial, Nat.min_le_left _ _, by omega, fun w _ _ _ => by omega⟩
  · rintro ⟨v, _, _, _⟩
    omega

-- V1 sends AddOffsetsToTxn first. V2 must enroll the group in TxnOffsetCommit.
def batchOffsetVersion (v2 : Bool) (ids : List Nat) (lo hi : Nat) : Option Nat :=
  let floor := if v2 then 5 else 0
  let ceiling := txnOffsetMax v2 ids
  if max lo floor ≤ min hi ceiling then some (min hi ceiling) else none

theorem batch_offsets_enroll_group (v2 : Bool) (ids : List Nat) (lo hi version : Nat)
    (sent : batchOffsetVersion v2 ids lo hi = some version) :
    lo ≤ version ∧ version ≤ hi ∧
      version = min hi (txnOffsetMax v2 ids) ∧
      ((v2 = false ∧ version ≤ 4) ∨ (v2 = true ∧ version ≥ 5)) := by
  cases v2 <;> simp [batchOffsetVersion, txnOffsetMax] at sent ⊢ <;> omega

-- V2 must receive the next identity. V1 must not ask for a new one.
def endTxnVersion (v2 : Bool) (lo hi : Nat) : Option Nat :=
  let floor := if v2 then 5 else 0
  let ceiling := if v2 then 5 else 4
  if max lo floor ≤ min hi ceiling then some (min hi ceiling) else none

theorem end_txn_preserves_mode (v2 : Bool) (lo hi v : Nat) :
    endTxnVersion v2 lo hi = some v ↔
      lo ≤ v ∧ v ≤ hi ∧ ((v2 = false ∧ v = min hi 4) ∨ (v2 = true ∧ v = 5)) := by
  cases v2 <;> simp [endTxnVersion] <;> omega

inductive BatchMode where
  | idempotent | v1 | v2
  deriving DecidableEq

def batchProduceVersion (mode : BatchMode) (zstd : Bool) (ids : List Nat) (lo hi : Nat) : Option Nat :=
  let floor := if mode = .v2 then 12 else if zstd then 7 else 3
  let ceiling := if mode = .v1 then 11 else if 0 ∈ ids ∨ ¬ids.Nodup then 12 else 13
  if max lo floor ≤ min hi ceiling then some (min hi ceiling) else none

theorem batch_produce_preserves_mode (mode : BatchMode) (zstd : Bool) (ids : List Nat) (lo hi v : Nat)
    (sent : batchProduceVersion mode zstd ids lo hi = some v) :
    lo ≤ v ∧ v ≤ hi ∧ 3 ≤ v ∧ v ≤ 13 ∧ (zstd → 7 ≤ v) ∧ (mode = .v1 → v ≤ 11) ∧
      (mode = .v2 → 12 ≤ v) ∧ (v = 13 → 0 ∉ ids ∧ ids.Nodup) := by
  by_cases bad : 0 ∈ ids ∨ ¬ids.Nodup
  · cases mode <;> cases zstd <;> simp [batchProduceVersion, bad] at sent ⊢ <;> omega
  · have good : 0 ∉ ids ∧ ids.Nodup := by simpa using bad
    cases mode <;> cases zstd <;> simp [batchProduceVersion, good] at sent ⊢ <;> omega

def canEncodeMember (version : Nat) (generation : Int) (member instanceId : Bool) : Bool :=
  version >= 3 || !(member || generation != -1 || instanceId)

theorem legacy_offsets_require_unknown_member (version : Nat) (generation : Int)
    (member instanceId : Bool) (legacy : version < 3) :
    canEncodeMember version generation member instanceId = true ↔
      generation = -1 ∧ member = false ∧ instanceId = false := by
  have old : ¬ version ≥ 3 := by omega
  cases member <;> cases instanceId <;> simp [canEncodeMember, old]

inductive AdminTarget where
  | fixed | leader | coordinator
  deriving DecidableEq

def afterDeparture (targets : List (AdminTarget × Int)) : List (Option Int) :=
  targets.map fun (route, id) => if route = .fixed then some id else none

theorem departed_broker_routes (targets : List (AdminTarget × Int)) :
    (afterDeparture targets).filterMap id =
      (targets.filter fun t => t.1 == .fixed).map Prod.snd ∧
    (afterDeparture targets).length = targets.length := by
  induction targets with
  | nil => simp [afterDeparture]
  | cons head tail ih =>
    obtain ⟨route, broker⟩ := head
    simp [afterDeparture] at ih
    cases route <;> simp [afterDeparture, ih, beq_iff_eq]

def listedOffset (version : Nat) (offset timestamp epoch : Int) : Int × Int × Option Int :=
  let decoded := if version ≥ 4 then epoch else -1
  (offset, timestamp, if decoded = -1 then none else some decoded)

theorem listed_offset_fields (version : Nat) (offset timestamp epoch : Int) :
    listedOffset version offset timestamp epoch =
      (offset, timestamp, if version < 4 ∨ epoch = -1 then none else some epoch) := by
  by_cases modern : 4 ≤ version
  · simp [listedOffset, modern, Nat.not_lt_of_le modern]
  · simp [listedOffset, modern, Nat.lt_of_not_ge modern]

def volumeBytes (version : Nat) (count : Int) : Option Int :=
  let decoded := if version ≥ 4 then count else -1
  if decoded = -1 then none else some decoded

theorem volume_bytes_present (version : Nat) (count value : Int) :
    volumeBytes version count = some value ↔ 4 ≤ version ∧ count ≠ -1 ∧ value = count := by
  by_cases modern : 4 ≤ version <;> simp [volumeBytes, modern, eq_comm]

def logDirVersion (lo hi : Nat) : Option Nat :=
  if max lo 1 ≤ min hi 5 then some (min hi 5) else none

theorem cordon_visible (lo hi v : Nat) (flag : Bool) (sent : logDirVersion lo hi = some v) :
    lo ≤ v ∧ v ≤ hi ∧ 1 ≤ v ∧ v ≤ 5 ∧
      ((if v ≥ 5 then flag else false) = true ↔ lo ≤ 5 ∧ 5 ≤ hi ∧ flag = true) := by
  unfold logDirVersion at sent
  split at sent <;> simp at sent
  cases flag <;> simp <;> omega

-- One count per returned topic. Only valid requested keys reach the broker.
def reassignmentResults (sent : List Nat) (counts : List Nat) (explicitError : Bool)
    (matched : Nat → Bool) : List (Nat × Bool) :=
  let reject := !explicitError && counts.sum != sent.length
  sent.map fun key => (key, !reject && matched key)

theorem reassignment_success_count (sent counts : List Nat) (matched : Nat → Bool) (key : Nat)
    (success : (key, true) ∈ reassignmentResults sent counts false matched) :
    counts.sum = sent.length ∧ key ∈ sent ∧ matched key = true := by
  by_cases same : counts.sum = sent.length
  · obtain ⟨a, ha, heq⟩ := List.mem_map.mp success
    simp [same] at heq
    obtain ⟨rfl, h⟩ := heq
    exact ⟨same, ha, h⟩
  · simp [reassignmentResults, same] at success

def quotaRemaining (throttle elapsed : Int) : Int :=
  max 0 (((throttle - elapsed + 2147483648) % 4294967296) - 2147483648)

theorem quota_time_remaining (throttle elapsed : Int)
    (lo : -2147483648 ≤ throttle - elapsed) (hi : throttle - elapsed < 2147483648) :
    quotaRemaining throttle elapsed = if elapsed < throttle then throttle - elapsed else 0 := by
  unfold quotaRemaining
  rw [Int.emod_eq_of_lt (by omega) (by omega)]
  split <;> omega

def unregisterResult : List Int → Option Int
  | [] => none
  | code :: rest => if code = 7 then unregisterResult rest else some code

theorem unregister_first_final (timeouts : Nat) (code : Int) (rest : List Int) (final : code ≠ 7) :
    unregisterResult (List.replicate timeouts 7 ++ code :: rest) = some code := by
  induction timeouts with
  | zero => simp [unregisterResult, final]
  | succ n ih => simp [List.replicate_succ, unregisterResult, ih]

theorem unregister_bounded_final (timeouts retries : Nat) (code : Int) (rest : List Int)
    (allowed : timeouts ≤ retries) (final : code ≠ 7) :
    unregisterResult ((List.replicate timeouts 7 ++ code :: rest).take (retries + 1)) = some code := by
  induction timeouts generalizing retries with
  | zero => simp [unregisterResult, final]
  | succ n ih =>
    cases retries with
    | zero => exact absurd allowed (Nat.not_succ_le_zero n)
    | succ r => simpa [List.replicate_succ, unregisterResult] using ih r (Nat.le_of_succ_le_succ allowed)

theorem unregister_retry_limit (retries : Nat) (rest : List Int) :
    unregisterResult ((List.replicate (retries + 1) 7 ++ rest).take (retries + 1)) = none := by
  induction retries with
  | zero => simp [unregisterResult]
  | succ n ih => simpa [List.replicate_succ, unregisterResult] using ih

end KStreams.KafkaVersions
