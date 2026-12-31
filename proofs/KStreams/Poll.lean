namespace KStreams.Poll

-- The records left in this poll, after filtering out control records and offsets before a seek.
-- Each element can name a different partition. The batch boundaries need not match the limit.
variable {α : Type}

structure State (α : Type) where
  sent : List α
  pending : List α

def collect (limit : Nat) (s : State α) : State α :=
  let room := limit - s.sent.length
  ⟨s.sent ++ s.pending.take room, s.pending.drop room⟩

theorem bounded (limit : Nat) (s : State α) (h : s.sent.length ≤ limit) :
    (collect limit s).sent.length ≤ limit := by
  simp only [collect, List.length_append, List.length_take]
  omega

theorem in_order (limit : Nat) (s : State α) :
    (collect limit s).sent ++ (collect limit s).pending = s.sent ++ s.pending := by
  simp [collect, List.append_assoc]

-- After delivering the prefix, the first unread offset is either usable or blocked.
inductive Cursor where
  | ready (offset : Nat)
  | blocked (offset : Nat)
  deriving DecidableEq

-- A poll cannot use the fetcher's later position to get past a decode error.
def afterPoll (cursor : Cursor) (next : Nat) (failed : Bool) : Cursor :=
  match cursor with
  | .blocked offset => .blocked offset
  | .ready _ => if failed then .blocked next else .ready next

theorem blocked_until_seek (start next : Nat) (polls : List (Nat × Bool)) :
    polls.foldl (fun c p => afterPoll c p.1 p.2) (afterPoll (.ready start) next true) =
      .blocked next := by
  induction polls with
  | nil => rfl
  | cons _ _ ih => exact ih

-- Fetches that started before the subscription changed must check it again on delivery.
inductive Eligibility where
  | active | assigning | revoking | resetting

def deliver (e : Eligibility) (c : Cursor) (next : Nat) (failed : Bool) : Cursor :=
  match e with
  | .active => afterPoll c next failed
  | _ => c

theorem pending_cannot_advance (e : Eligibility) (h : e ≠ .active) (c : Cursor)
    (replies : List (Nat × Bool)) :
    replies.foldl (fun pos r => deliver e pos r.1 r.2) c = c := by
  induction replies with
  | nil => rfl
  | cons _ _ ih =>
    cases e with
    | active => exact False.elim (h rfl)
    | _ => exact ih

-- A fetch with a position but no leader depends on a background metadata lookup.
-- Keep at most one pending failure and leave the cursor alone.
structure Lookup (α : Type) where
  cursor : Cursor
  pending : Option α

def failedLookup (s : Lookup α) (missing terminal : Bool) (error : α) : Lookup α :=
  if missing && terminal then { s with pending := s.pending.or (some error) } else s

def pollLookup (s : Lookup α) : Option α × Lookup α :=
  (s.pending, { s with pending := none })

theorem report_missing_leader_once (c : Cursor) (error later : α) :
    let empty : Lookup α := ⟨c, none⟩
    let failed := failedLookup empty true true error
    let again := failedLookup failed true true later
    pollLookup again = (some error, empty) ∧ (pollLookup (pollLookup again).2).1 = none ∧
      failedLookup empty false true error = empty ∧ failedLookup empty true false error = empty :=
  ⟨rfl, rfl, rfl, rfl⟩

end KStreams.Poll
