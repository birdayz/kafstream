//! What has to hold for every history (K-26 in `docs/spec`), as functions of what was asked, what came back, and what the
//! cluster has in the end.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::time::Duration;

use crate::history::{Entry, Event, Id, Logs, Outcome, Tp, What};

/// So long may a call take when there are no more faults.
pub const BOUND: Duration = Duration::from_secs(150);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Property {
    /// 1: what was acknowledged is there, once and in order.
    Acknowledged,
    /// 2: the rest is there at most once, and the caller knows.
    AtMostOnce,
    /// 3: transactions are seen as a whole or not at all.
    Transactions,
    /// Readers get what is there, all of it and in order.
    Reading,
    /// 4: groups process everything, and do not commit what they have not seen.
    Groups,
    /// 5: a partition has one owner in each generation.
    Owners,
    /// 6: nobody waits forever.
    GetsOn,
    /// 7: nothing is left.
    NothingLeft,
    /// Without faults, there are no errors.
    NoErrors,
    /// The client has panicked, or has sent something that no broker understands.
    Sane,
    /// The same seed has done something else.
    Repeatable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation {
    pub property: Property,
    pub what: String,
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: {}", self.property, self.what)
    }
}

fn wrong(property: Property, what: String) -> Violation {
    Violation { property, what }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    /// Nothing was said about it.
    Open,
    Acked(Option<i64>),
    Refused,
    Unknown,
    Withdrawn,
}

struct Written {
    producer: u64,
    client: u32,
    txn: Option<u64>,
    to: Tp,
    source: Option<Id>,
    /// Which one it was, of all.
    at: usize,
    fate: Fate,
}

/// What is known about each record.
struct Records {
    all: BTreeMap<Id, Written>,
    /// Producers that may write a record twice, in another order, or lose it.
    twice: BTreeSet<u64>,
    unordered: BTreeSet<u64>,
    unsure: BTreeSet<u64>,
}

impl Records {
    fn new(events: &[Event]) -> Self {
        let mut all = BTreeMap::new();
        let (mut twice, mut unordered, mut unsure) =
            <(BTreeSet<_>, BTreeSet<_>, BTreeSet<_>)>::default();
        for (at, e) in events.iter().enumerate() {
            let mut fate = |id: &Id, fate| {
                if let Some(w) = all.get_mut(id) {
                    let w: &mut Written = w;
                    w.fate = fate;
                }
            };
            match &e.what {
                What::Acked(id, offset) => fate(id, Fate::Acked(*offset)),
                What::Refused(id) => fate(id, Fate::Refused),
                What::Unknown(id) => fate(id, Fate::Unknown),
                What::Withdrawn(id) => fate(id, Fate::Withdrawn),
                What::Placed(id, partition) => {
                    if let Some(w) = all.get_mut(id) {
                        w.to.1 = *partition;
                    }
                }
                What::Producer {
                    producer,
                    once,
                    ordered,
                    sure,
                } => {
                    twice.extend((!once).then_some(*producer));
                    unordered.extend((!ordered).then_some(*producer));
                    unsure.extend((!sure).then_some(*producer));
                }
                What::Write {
                    producer,
                    txn,
                    to,
                    id,
                    source,
                } => {
                    let written = Written {
                        producer: *producer,
                        client: e.client,
                        txn: *txn,
                        to: *to,
                        source: *source,
                        at,
                        fate: Fate::Open,
                    };
                    all.insert(*id, written);
                }
                _ => {}
            }
        }
        Records {
            all,
            twice,
            unordered,
            unsure,
        }
    }
}

pub fn all(events: &[Event], logs: &Logs) -> Vec<Violation> {
    let records = Records::new(events);
    let checks = [
        nothing_foreign(&records, logs),
        acknowledged(&records, logs),
        in_order(&records, logs),
        at_most_once(&records, logs),
        callers_know(events, &records),
        transactions(events, &records, logs),
        reading(events, logs),
        groups(events, logs),
        processed_once(events, &records, logs),
        owners(events),
        gets_on(events),
        nothing_left(events),
    ];
    checks.into_iter().flatten().collect()
}

/// The cluster has only what somebody has written, in the right partition.
fn nothing_foreign(records: &Records, logs: &Logs) -> Vec<Violation> {
    let mut bad = Vec::new();
    for (tp, log) in &logs.parts {
        for e in log {
            let written = e.id.and_then(|id| records.all.get(&id));
            match written {
                // Nobody knows the partition if the producer had no time to choose one.
                Some(w) if w.to == *tp || (w.to.0 == tp.0 && w.to.1 < 0) => {}
                Some(w) => bad.push(wrong(
                    Property::Acknowledged,
                    format!("{e:?} in {tp:?} was for {:?}", w.to),
                )),
                None => bad.push(wrong(
                    Property::Acknowledged,
                    format!("nobody has written {e:?} in {tp:?}"),
                )),
            }
        }
    }
    bad
}

fn acknowledged(records: &Records, logs: &Logs) -> Vec<Violation> {
    // More than one offset if the producer is not idempotent.
    let mut there: HashMap<Id, Vec<i64>> = HashMap::new();
    for e in logs.parts.values().flatten() {
        if let Some(id) = e.id {
            there.entry(id).or_default().push(e.offset);
        }
    }
    let mut bad = Vec::new();
    for (id, w) in &records.all {
        if w.fate == Fate::Withdrawn && there.contains_key(id) {
            bad.push(wrong(
                Property::AtMostOnce,
                format!("the producer has not taken record {id}, and it is there"),
            ));
        }
        let Fate::Acked(said) = w.fate else {
            continue;
        };
        if records.unsure.contains(&w.producer) {
            continue;
        }
        let to = w.to;
        match (there.get(id), said) {
            (None, _) => bad.push(wrong(
                Property::Acknowledged,
                format!("record {id} for {to:?} was acknowledged, and is not there"),
            )),
            (Some(offsets), Some(said)) if !offsets.contains(&said) => bad.push(wrong(
                Property::Acknowledged,
                format!("record {id} is at {to:?}@{offsets:?}, not at {said}"),
            )),
            _ => {}
        }
    }
    bad
}

/// First appearances and the offsets reported to an ordered producer follow the order of its calls.
fn in_order(records: &Records, logs: &Logs) -> Vec<Violation> {
    let mut bad = Vec::new();
    for (tp, log) in &logs.parts {
        let mut last: BTreeMap<u64, (usize, Id)> = BTreeMap::new();
        let mut last_ack: BTreeMap<u64, (usize, Id, i64)> = BTreeMap::new();
        let mut seen = BTreeSet::new();
        for entry in log {
            let Some(id) = entry.id else { continue };
            let Some(w) = records.all.get(&id) else {
                continue;
            };
            if records.unordered.contains(&w.producer) {
                continue;
            }
            let can_repeat = records.twice.contains(&w.producer);
            // A lost answer can repeat a whole batch. Its copies are not new calls.
            if (!can_repeat || seen.insert(id))
                && let Some((at, prev)) = last.insert(w.producer, (w.at, id))
                && at > w.at
            {
                bad.push(wrong(
                    Property::Acknowledged,
                    format!("{tp:?} has record {id} after {prev}, which was sent later"),
                ));
            }
            // The producer can acknowledge a copy. Check that order separately from first appearances.
            if can_repeat
                && matches!(w.fate, Fate::Acked(Some(offset)) if offset == entry.offset)
                && let Some((at, prev, offset)) =
                    last_ack.insert(w.producer, (w.at, id, entry.offset))
                && (at > w.at || offset >= entry.offset)
            {
                bad.push(wrong(
                    Property::Acknowledged,
                    format!("{tp:?} has acknowledged offset {} for record {id} after {offset} for record {prev}, out of call order", entry.offset),
                ));
            }
        }
    }
    bad
}

fn at_most_once(records: &Records, logs: &Logs) -> Vec<Violation> {
    let mut bad = Vec::new();
    for (tp, log) in &logs.parts {
        let mut seen = BTreeMap::new();
        for e in log {
            let Some(id) = e.id else { continue };
            let of = records.all.get(&id).map(|w| w.producer);
            if of.is_some_and(|p| records.twice.contains(&p)) {
                continue;
            }
            if let Some(first) = seen.insert(id, e.offset) {
                let fate = records.all.get(&id).map(|w| w.fate);
                let property = match fate {
                    Some(Fate::Acked(_)) => Property::Acknowledged,
                    _ => Property::AtMostOnce,
                };
                bad.push(wrong(
                    property,
                    format!(
                        "record {id} is in {tp:?} at {first} and {}, {fate:?}",
                        e.offset
                    ),
                ));
            }
        }
    }
    bad
}

/// Each record has an answer, unless its process has died before that.
fn callers_know(events: &[Event], records: &Records) -> Vec<Violation> {
    let mut died: BTreeMap<u32, usize> = BTreeMap::new();
    for (at, e) in events.iter().enumerate() {
        if e.what == What::Died {
            died.insert(e.client, at);
        }
    }
    let ended: BTreeSet<u64> = (events.iter())
        .filter_map(|e| match e.what {
            What::Ended { txn, .. } => Some(txn),
            _ => None,
        })
        .collect();
    let silent = records.all.iter().filter(|(_, w)| {
        w.fate == Fate::Open
            && died.get(&w.client).is_none_or(|d| *d < w.at)
            && w.txn.is_none_or(|t| !ended.contains(&t))
            // Tasks of a group end when others get the partition.
            && w.source.is_none()
    });
    let bad = silent.map(|(id, w)| {
        wrong(
            Property::AtMostOnce,
            format!(
                "nobody has said what has become of record {id} for {:?}",
                w.to
            ),
        )
    });
    bad.collect()
}

#[derive(Default)]
struct Txn {
    /// Somebody has asked for it.
    commit: bool,
    abort: bool,
    committed: bool,
    aborted: bool,
    records: Vec<Id>,
}

fn transactions(events: &[Event], records: &Records, logs: &Logs) -> Vec<Violation> {
    let mut txns: BTreeMap<u64, Txn> = BTreeMap::new();
    for e in events {
        match &e.what {
            What::Write {
                txn: Some(txn), id, ..
            } => txns.entry(*txn).or_default().records.push(*id),
            What::End { txn, commit, .. } => {
                let t = txns.entry(*txn).or_default();
                *(if *commit { &mut t.commit } else { &mut t.abort }) = true;
            }
            What::Ended {
                txn,
                commit,
                outcome: Outcome::Ok,
            } => {
                let t = txns.entry(*txn).or_default();
                *(if *commit {
                    &mut t.committed
                } else {
                    &mut t.aborted
                }) = true;
            }
            _ => {}
        }
    }
    let visible: BTreeSet<Id> = (logs.parts.values().flatten())
        .filter(|e| e.committed)
        .filter_map(|e| e.id)
        .collect();
    let mut bad = Vec::new();
    for (n, t) in &txns {
        // What is unknown does not have to be a part of it.
        let sure = |id: &&Id| {
            let fate = records.all[*id].fate;
            fate != Fate::Unknown && fate != Fate::Withdrawn
        };
        let is_there = |id: &&Id| visible.contains(*id);
        let (there, away): (Vec<Id>, Vec<Id>) =
            t.records.iter().filter(sure).partition(|id| is_there(id));
        let any = t.records.iter().any(|id| is_there(&id));
        let mut say = |what: &str| {
            bad.push(wrong(
                Property::Transactions,
                format!("transaction {n} {what}: records {there:?} are visible, {away:?} are not"),
            ));
        };
        if t.committed && !away.is_empty() {
            say("was committed");
        } else if t.aborted && any {
            say("was aborted");
        } else if !t.commit && any {
            say("was never to be committed");
        } else if !there.is_empty() && !away.is_empty() {
            say("is there in part");
        }
        if t.committed && t.aborted {
            say("was committed and aborted");
        }
        let refused = |id: &&Id| records.all[*id].fate == Fate::Refused;
        if t.committed && t.records.iter().any(|id| refused(&id)) {
            say("was committed without a record that was refused");
        }
    }
    bad
}

struct Reader<'a> {
    client: u32,
    from: Tp,
    /// What it has to get next.
    left: std::slice::Iter<'a, Entry>,
    /// Only the reader knows where it starts.
    anywhere: bool,
    committed: bool,
    failed: bool,
}

/// A reader gets everything from its first offset on, in order and without gaps.
fn reading(events: &[Event], logs: &Logs) -> Vec<Violation> {
    let mut readers: BTreeMap<u64, Reader> = BTreeMap::new();
    let mut bad = Vec::new();
    for e in events {
        match &e.what {
            What::Subscribed {
                reader,
                from,
                offset,
                committed,
                ..
            } => {
                let log = logs.parts.get(from).map_or(&[][..], |l| l);
                let first = log.partition_point(|e| e.offset < *offset);
                let new = Reader {
                    client: e.client,
                    from: *from,
                    left: log[first..].iter(),
                    anywhere: *offset < 0,
                    committed: *committed,
                    failed: false,
                };
                readers.insert(*reader, new);
            }
            What::Read { reader, offset, id } => {
                let Some(r) = readers.get_mut(reader) else {
                    continue;
                };
                if std::mem::take(&mut r.anywhere) {
                    let log = r.left.as_slice();
                    r.left = log[log.partition_point(|e| e.offset < *offset)..].iter();
                }
                let committed = r.committed;
                let want = r.left.find(|e| e.committed || !committed);
                let same = want.is_some_and(|w| w.offset == *offset && w.id == *id);
                if !same && !r.failed {
                    r.failed = true;
                    let (client, from) = (r.client, r.from);
                    bad.push(wrong(
                        Property::Reading,
                        format!(
                            "client {client} reads record {id:?} at {from:?}@{offset}, and {want:?} is next"
                        ),
                    ));
                }
            }
            What::Complete(reader) => {
                let Some(r) = readers.get_mut(reader) else {
                    continue;
                };
                let committed = r.committed;
                if let Some(next) = r.left.find(|e| e.committed || !committed)
                    && !r.failed
                    && !r.anywhere
                {
                    bad.push(wrong(
                        Property::Reading,
                        format!(
                            "client {} is done with {:?}, and has not seen {next:?}",
                            r.client, r.from
                        ),
                    ));
                }
            }
            _ => {}
        }
    }
    bad
}

fn groups(events: &[Event], logs: &Logs) -> Vec<Violation> {
    // Of each group and partition: offsets that some member has seen.
    let mut seen: BTreeMap<(&str, Tp), BTreeSet<i64>> = BTreeMap::new();
    let mut readers: BTreeMap<u64, (&str, Tp)> = BTreeMap::new();
    let mut bad = Vec::new();
    let visible = |tp: &Tp, to: i64| {
        let log = logs.parts.get(tp).into_iter().flatten();
        log.filter(move |e| e.committed && e.offset < to)
            .map(|e| e.offset)
    };
    let mut commit = |seen: &BTreeMap<_, BTreeSet<i64>>, group: &str, tp: Tp, to: i64| {
        let of = seen.get(&(group, tp));
        let missing = visible(&tp, to).find(|o| !of.is_some_and(|s| s.contains(o)));
        if let Some(o) = missing {
            bad.push(wrong(
                Property::Groups,
                format!("group {group} is about to commit {tp:?}@{to}, and nobody has seen {o}"),
            ));
        }
    };
    for e in events {
        match &e.what {
            What::Subscribed {
                reader,
                group: Some(group),
                from,
                ..
            } => drop(readers.insert(*reader, (group, *from))),
            What::Read { reader, offset, .. } => {
                if let Some(of) = readers.get(reader) {
                    seen.entry(*of).or_default().insert(*offset);
                }
            }
            What::End {
                commit: true,
                offsets,
                ..
            } => {
                for (group, tp, to) in offsets {
                    commit(&seen, group, *tp, *to);
                }
            }
            What::Commit { group, offsets, .. } => {
                for (tp, to) in offsets {
                    commit(&seen, group, *tp, *to);
                }
            }
            _ => {}
        }
    }
    // At the end of a run, groups have everything.
    for ((group, tp), at) in &logs.groups {
        let end = logs.ends.get(tp).copied().unwrap_or(0);
        if *at != end {
            bad.push(wrong(
                Property::Groups,
                format!("group {group} is at {tp:?}@{at}, and the end is {end}"),
            ));
        }
        let of = seen.get(&(group.as_str(), *tp));
        if let Some(o) = visible(tp, end).find(|o| !of.is_some_and(|s| s.contains(o))) {
            bad.push(wrong(
                Property::Groups,
                format!("nobody in group {group} has seen {tp:?}@{o}"),
            ));
        }
    }
    bad
}

/// Results that are written in the same transaction as the offsets are there exactly once.
fn processed_once(events: &[Event], records: &Records, logs: &Logs) -> Vec<Violation> {
    // Topics with results, and where they come from.
    let mut topics: BTreeMap<u8, BTreeSet<u8>> = BTreeMap::new();
    for e in events {
        if let What::Write {
            to,
            source: Some(source),
            ..
        } = &e.what
            && let Some(from) = records.all.get(source)
        {
            topics.entry(to.0).or_default().insert(from.to.0);
        }
    }
    let mut bad = Vec::new();
    let committed = |topic: u8| {
        let parts = logs.parts.iter().filter(move |(tp, _)| tp.0 == topic);
        parts.flat_map(|(_, log)| log.iter().filter(|e| e.committed).filter_map(|e| e.id))
    };
    for (to, from) in topics {
        let mut results: BTreeMap<Id, u32> = BTreeMap::new();
        for id in committed(to) {
            if let Some(source) = records.all.get(&id).and_then(|w| w.source) {
                *results.entry(source).or_default() += 1;
            }
        }
        // A producer that is not idempotent can write a record twice.
        let mut sources: BTreeMap<Id, u32> = BTreeMap::new();
        for id in from.iter().copied().flat_map(committed) {
            *sources.entry(id).or_default() += 1;
        }
        for (id, times) in sources {
            let n = results.remove(&id).unwrap_or(0);
            if n != times {
                bad.push(wrong(
                    Property::Groups,
                    format!("t{to} has {n} results for record {id}, which is there {times} times"),
                ));
            }
        }
        for id in results.keys() {
            bad.push(wrong(
                Property::Transactions,
                format!("t{to} has a result for record {id}, which was not committed"),
            ));
        }
    }
    bad
}

fn owners(events: &[Event]) -> Vec<Violation> {
    let mut owners: BTreeMap<(&str, u64, Tp), u32> = BTreeMap::new();
    let mut bad = Vec::new();
    for e in events {
        let What::Assigned {
            group,
            generation,
            parts,
        } = &e.what
        else {
            continue;
        };
        for tp in parts {
            let owner = owners.insert((group, *generation, *tp), e.client);
            if let Some(other) = owner.filter(|o| *o != e.client) {
                bad.push(wrong(
                    Property::Owners,
                    format!(
                        "clients {other} and {} have {tp:?} in generation {generation} of {group}",
                        e.client
                    ),
                ));
            }
        }
    }
    bad
}

fn gets_on(events: &[Event]) -> Vec<Violation> {
    let mut bad = Vec::new();
    let calm = events.iter().find(|e| e.what == What::Calm).map(|e| e.at);
    let mut open: BTreeMap<u64, (&Event, &str)> = BTreeMap::new();
    for e in events {
        match &e.what {
            What::Called(call, name) => drop(open.insert(*call, (e, name))),
            What::Returned(call, _) => {
                let Some((called, name)) = open.remove(call) else {
                    continue;
                };
                let from = calm.map_or(called.at, |c| c.max(called.at));
                if calm.is_some() && e.at.saturating_sub(from) > BOUND {
                    bad.push(wrong(
                        Property::GetsOn,
                        format!(
                            "client {}: {name} took {:?} without any fault",
                            e.client,
                            e.at - from
                        ),
                    ));
                }
            }
            What::Died => open.retain(|_, (c, _)| c.client != e.client),
            What::Stuck(behind) => {
                let calls = open
                    .values()
                    .map(|(c, n)| format!("client {}: {n}", c.client));
                let calls: Vec<_> = calls.collect();
                bad.push(wrong(
                    Property::GetsOn,
                    format!("nothing happens any more, open are {calls:?}, behind are {behind:?}"),
                ));
            }
            _ => {}
        }
    }
    bad
}

fn nothing_left(events: &[Event]) -> Vec<Violation> {
    let left = events.iter().filter_map(|e| match e.what {
        What::Left { tasks, connections } if tasks + connections > 0 => Some(wrong(
            Property::NothingLeft,
            format!("{tasks} tasks and {connections} connections are left"),
        )),
        _ => None,
    });
    left.collect()
}

/// For runs in which nothing bad happens.
pub fn no_errors(events: &[Event]) -> Vec<Violation> {
    let mut names: BTreeMap<u64, &str> = BTreeMap::new();
    let mut bad = one_at_a_time(events);
    for e in events {
        match &e.what {
            What::Called(call, name) => drop(names.insert(*call, name)),
            What::Failed(error) => bad.push(wrong(
                Property::NoErrors,
                format!("client {}: {error}", e.client),
            )),
            What::Returned(call, Outcome::Err(error)) => {
                let name = names.get(call).copied().unwrap_or_default();
                bad.push(wrong(
                    Property::NoErrors,
                    format!("client {}: {name}: {error}", e.client),
                ));
            }
            _ => {}
        }
    }
    bad
}

/// Without faults, a partition is given to a member only after the one before has finished with it.
fn one_at_a_time(events: &[Event]) -> Vec<Violation> {
    let mut owners: BTreeMap<(&str, Tp), u32> = BTreeMap::new();
    let mut bad = Vec::new();
    // Not every kind of member says when it has finished.
    let says = |e: &Event| match &e.what {
        What::Released { group, .. } => Some(group.clone()),
        _ => None,
    };
    let say: BTreeSet<String> = events.iter().filter_map(says).collect();
    for e in events {
        match &e.what {
            What::Assigned { group, parts, .. } if say.contains(group) => {
                for tp in parts {
                    let before = owners.insert((group, *tp), e.client);
                    if let Some(other) = before.filter(|b| *b != e.client) {
                        bad.push(wrong(
                            Property::Owners,
                            format!(
                                "client {} gets {tp:?} of {group} at {:?}, and client {other} still has it",
                                e.client, e.at
                            ),
                        ));
                    }
                }
            }
            What::Released { group, parts } => {
                for tp in parts {
                    if owners.get(&(group.as_str(), *tp)) == Some(&e.client) {
                        owners.remove(&(group.as_str(), *tp));
                    }
                }
            }
            _ => {}
        }
    }
    bad
}
