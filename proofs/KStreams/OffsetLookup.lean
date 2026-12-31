/-! Completion of one round of offset requests to several leaders. -/
namespace KStreams.OffsetLookup

inductive Round where
  | waiting (repliesLeft : Nat)
  | complete
  | failed

inductive Reply where
  | nonterminal
  | terminal

def receive : Round → Reply → Round
  | .waiting _, .terminal => .failed
  | .waiting (.succ (.succ n)), .nonterminal => .waiting (.succ n)
  | .waiting _, .nonterminal => .complete
  | .complete, _ => .complete
  | .failed, _ => .failed

theorem terminal_does_not_wait (otherLeaders : Nat) :
    receive (.waiting (otherLeaders + 1)) .terminal = .failed := rfl

-- A reset is not an all-or-nothing lookup. A leader can report both kinds of result.
inductive Position where
  | waiting (strategy : Nat)
  | ready (offset : Nat)

def reset (p : Position) (asked : Nat) (answer : Option Nat) : Position :=
  match p, answer with
  | .waiting wanted, some offset => if wanted = asked then .ready offset else p
  | _, _ => p

def resetPair (left right : Position) (a b : Nat) (x y : Option Nat) : Position × Position :=
  (reset left a x, reset right b y)

theorem other_reset_does_not_block (other : Position) (a b offset : Nat) (y : Option Nat) :
    (resetPair (.waiting a) other a b (some offset) y).1 = .ready offset := by
  change (if a = a then Position.ready offset else Position.waiting a) = .ready offset
  exact ite_eq_left rfl

theorem seek_wins (offset asked : Nat) (answer : Option Nat) :
    reset (.ready offset) asked answer = .ready offset := by
  cases answer <;> rfl

-- Learning the first leader is not a failed request.
def retryAt (now backoff : Nat) (leaderFound : Bool) : Nat :=
  if leaderFound then now else now + backoff

theorem first_attempt_needs_no_backoff (now backoff : Nat) :
    retryAt now backoff true = now := rfl

theorem missing_leader_backs_off (now backoff : Nat) :
    retryAt now backoff false = now + backoff := rfl

end KStreams.OffsetLookup
