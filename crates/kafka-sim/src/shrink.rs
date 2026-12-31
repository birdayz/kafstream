//! Finds the smallest plan that still fails.

use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use crate::check::{Property, Violation};
use crate::workload::{Batches, Consumer, Do, Plan, Records, Role, Step};

/// Leaves out one part after the other. `fails` says what is wrong with a plan. The result fails in the same way.
///
/// Without a part, everything after it happens at another time. So each plan gets a few seeds for what is left to chance.
pub fn shrink(
    plan: &Plan,
    property: Property,
    threads: usize,
    fails: impl Fn(&Plan) -> Vec<Violation> + Sync,
) -> Plan {
    let mut best = plan.clone();
    // A smaller size of the parts that are left out, when nothing is left to do with a bigger one.
    let mut chunk = 16;
    let mut left: usize = 20_000;
    loop {
        let before = best.clone();
        let mut at = 0;
        while let Some(smaller) = nth(&best, at, chunk) {
            at += 1;
            if smaller == best || left == 0 {
                continue;
            }
            let tries: Vec<Plan> = (0..16)
                .map(|i| Plan {
                    seed: best.seed.wrapping_add(i * 1_000_003),
                    ..smaller.clone()
                })
                .collect();
            left = left.saturating_sub(tries.len());
            if let Some(plan) = first(&tries, threads, |p| {
                fails(p).iter().any(|v| v.property == property)
            }) {
                best = plan;
                at = at.saturating_sub(1);
            }
        }
        if best == before {
            if chunk == 1 {
                return best;
            }
            chunk /= 2;
        }
    }
}

/// The first one for which it is true, no matter how many threads there are.
fn first(plans: &[Plan], threads: usize, is: impl Fn(&Plan) -> bool + Sync) -> Option<Plan> {
    let next = AtomicUsize::new(0);
    let found = Mutex::new(usize::MAX);
    std::thread::scope(|s| {
        for _ in 0..threads.clamp(1, plans.len()) {
            s.spawn(|| {
                loop {
                    let i = next.fetch_add(1, Relaxed);
                    if i >= plans.len() || i > *found.lock().expect("no panics here") {
                        return;
                    }
                    if is(&plans[i]) {
                        let mut found = found.lock().expect("no panics here");
                        *found = i.min(*found);
                    }
                }
            });
        }
    });
    let found = found.into_inner().expect("no panics here");
    plans.get(found).cloned()
}

fn without<T: Clone>(all: &[T], at: usize, chunk: usize) -> Vec<T> {
    let to = (at + chunk).min(all.len());
    [&all[..at], &all[to..]].concat()
}

/// Of a client that has some.
fn steps_of(role: &mut Role) -> &mut Vec<Step> {
    match role {
        Role::Batches(Batches { steps, .. }) | Role::Records(Records { steps, .. }) => steps,
        _ => unreachable!("only writers have steps"),
    }
}

type Change = Box<dyn Fn(&mut Plan)>;

/// The plan without one of its parts. `None` when there are no more.
fn nth(plan: &Plan, mut n: usize, chunk: usize) -> Option<Plan> {
    let mut p = plan.clone();
    if n < plan.clients.len() {
        let gone = p.clients.remove(n).name;
        p.faults.retain(|f| f.client() != Some(gone));
        return Some(p);
    }
    n -= plan.clients.len();
    let chunks = plan.faults.len().div_ceil(chunk);
    if n < chunks {
        p.faults = without(&plan.faults, n * chunk, chunk);
        return Some(p);
    }
    n -= chunks;
    for (i, c) in plan.clients.iter().enumerate() {
        match &c.role {
            Role::Batches(Batches { steps, .. }) | Role::Records(Records { steps, .. }) => {
                let chunks = steps.len().div_ceil(chunk);
                if n < chunks {
                    let fewer = without(steps, n * chunk, chunk);
                    *steps_of(&mut p.clients[i].role) = fewer;
                    return Some(p);
                }
                n -= chunks;
            }
            Role::Consumer(c) => {
                if n < c.shifts.len() {
                    let mut c = c.clone();
                    c.shifts.remove(n);
                    p.clients[i].role = Role::Consumer(c);
                    return Some(p);
                }
                n -= c.shifts.len();
            }
            Role::Worker(w) => {
                if n < w.shifts.len() {
                    let mut w = w.clone();
                    w.shifts.remove(n);
                    p.clients[i].role = Role::Worker(w);
                    return Some(p);
                }
                n -= w.shifts.len();
            }
            Role::Reader(_) => {}
        }
    }
    if chunk > 1 {
        return None;
    }
    // Everything is as small as it gets, so now it gets simple.
    let mut simpler: Vec<Change> = vec![
        Box::new(|p| p.chance = false),
        Box::new(|p| p.buffer = 1 << 16),
        Box::new(|p| p.clients.iter_mut().for_each(|c| c.starts = 0)),
        Box::new(|p| p.clients.iter_mut().for_each(|c| c.clock = 0)),
    ];
    for (i, c) in plan.clients.iter().enumerate() {
        match &c.role {
            Role::Batches(Batches { steps, .. }) | Role::Records(Records { steps, .. }) => {
                simpler.push(Box::new(move |p| match &mut p.clients[i].role {
                    Role::Batches(b) => b.codec = 0,
                    Role::Records(r) => r.codec = 0,
                    _ => {}
                }));
                simpler.push(Box::new(move |p| {
                    if let Role::Records(r) = &mut p.clients[i].role {
                        (r.linger_ms, r.buffer_memory, r.any_partition) = (0, 1 << 20, false);
                    }
                }));
                for (j, step) in steps.iter().enumerate() {
                    let edit = move |p: &mut Plan, f: &dyn Fn(&mut Step)| {
                        f(&mut steps_of(&mut p.clients[i].role)[j]);
                    };
                    if step.cancel.is_some() {
                        simpler.push(Box::new(move |p| edit(p, &|s| s.cancel = None)));
                    }
                    match &step.what {
                        Do::Send(parts) => {
                            for k in 0..parts.len().min(4) {
                                simpler.push(Box::new(move |p| {
                                    edit(p, &|s| {
                                        if let Do::Send(parts) = &mut s.what
                                            && parts.len() > 1
                                        {
                                            parts.remove(k.min(parts.len() - 1));
                                        }
                                    });
                                }));
                            }
                            simpler.push(Box::new(move |p| {
                                edit(p, &|s| {
                                    if let Do::Send(parts) = &mut s.what {
                                        for p in parts {
                                            (p.count, p.size) = (1, 0);
                                        }
                                    }
                                });
                            }));
                        }
                        Do::Pause(_) => simpler.push(Box::new(move |p| {
                            edit(p, &|s| {
                                if let Do::Pause(ms) = &mut s.what {
                                    // Down to round numbers.
                                    *ms = if *ms > 1000 { 1000 } else { *ms / 2 };
                                }
                            });
                        })),
                        _ => {}
                    }
                }
            }
            Role::Consumer(c) => {
                let change = move |f: fn(&mut Consumer)| -> Change {
                    Box::new(move |p| {
                        if let Role::Consumer(c) = &mut p.clients[i].role {
                            f(c);
                        }
                    })
                };
                simpler.push(change(|c| c.pauses = 0));
                simpler.push(change(|c| c.cancels = 0));
                simpler.push(change(|c| c.seeks = 0));
                simpler.push(change(|c| c.async_commits = 0));
                simpler.push(change(|c| c.is_static = false));
                simpler.push(change(|c| c.closes = true));
                if c.topics.len() > 1 {
                    simpler.push(change(|c| {
                        c.topics.pop();
                    }));
                    simpler.push(change(|c| {
                        c.topics.remove(0);
                    }));
                }
            }
            Role::Reader(_) => simpler.push(Box::new(move |p| {
                if let Role::Reader(r) = &mut p.clients[i].role {
                    (r.pauses, r.subscribes_again, r.cancels) = (0, 0, 0);
                }
            })),
            Role::Worker(_) => simpler.push(Box::new(move |p| {
                if let Role::Worker(w) = &mut p.clients[i].role {
                    w.is_static = false;
                }
            })),
        }
    }
    simpler.get(n)?(&mut p);
    Some(p)
}
