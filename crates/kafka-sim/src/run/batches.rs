//! Clients that use the parts below the general ones: batches that somebody else has made, streams of partitions, and
//! membership with an own assignor.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use bytes::Bytes;
use futures::future::{Either, join_all};
use kafka_client::compression::KafkaCompression;
use kafka_client::fetcher::Fetcher;
use kafka_client::group::{self, Assignor, GroupConfig};
use kafka_client::producer::{BatchProducer, OffsetCommit, Topic};
use kafka_client::records::BatchBuilder;
use kafka_client::{Client, Error, Result};
use tokio::sync::{Notify, watch};
use tokio::time::sleep;

use super::{AbortOnDrop, CODECS, Me, group_name, outcome, polled, topic};
use crate::history::{Content, Id, Tp, What};
use crate::workload::{Batches, Do, Reader, Step, Worker};

fn push(b: &mut BatchBuilder, id: Id, size: u32) {
    let c = Content::new(id, size);
    b.push(c.timestamp, c.key.as_deref(), Some(&c.value));
}

/// A producer, and what has not been acknowledged yet.
struct Open {
    number: u64,
    producer: BatchProducer,
    txn: Option<u64>,
    waiting: Vec<Id>,
}

pub(super) async fn batches(me: &Me, plan: &Batches, at: &AtomicUsize) {
    let client = me.connect().await;
    let mut open: Option<Open> = None;
    let codec = CODECS[usize::from(plan.codec) % CODECS.len()];
    let limit = Duration::from_millis(plan.timeout_ms.into());
    let id = format!("writer-{}", me.name);
    while let Some(Step { what, cancel }) = plan.steps.get(at.fetch_add(1, Relaxed)) {
        match what {
            Do::Pause(ms) => {
                sleep(Duration::from_millis((*ms).into())).await;
                continue;
            }
            Do::Reopen => {
                forget(me, &mut open);
                continue;
            }
            _ => {}
        }
        while open.is_none() {
            let new = async {
                match plan.transactional {
                    true => BatchProducer::transactional(client.clone(), &id, limit, codec).await,
                    false => BatchProducer::idempotent(client.clone(), codec).await,
                }
            };
            // This can be cancelled as well.
            match me.call("new producer".into(), *cancel, new).await {
                Some(Ok(producer)) => {
                    open = Some(Open {
                        number: me.w.history.number(),
                        producer,
                        txn: None,
                        waiting: Vec::new(),
                    });
                }
                _ => sleep(Duration::from_millis(100)).await,
            }
            if cancel.is_some() && open.is_none() {
                break;
            }
        }
        let Some(o) = &mut open else { continue };
        let is_fine = match what {
            Do::Send(parts) => {
                let mut all: Vec<(Topic, i32, BatchBuilder)> = Vec::new();
                let mut ids = Vec::new();
                let mut txn = o.txn;
                if plan.transactional {
                    txn = txn.or_else(|| Some(me.w.history.number()));
                    o.txn = txn;
                }
                for p in parts {
                    let mut b = BatchBuilder::default();
                    for _ in 0..p.count {
                        let id = me.w.history.number();
                        push(&mut b, id, p.size);
                        me.add(What::Write {
                            producer: o.number,
                            txn,
                            to: p.to,
                            id,
                            source: None,
                        });
                        ids.push(id);
                    }
                    all.push((topic(p.to.0).into(), p.to.1, b));
                }
                let send = o
                    .producer
                    .send(all.iter_mut().map(|(t, p, b)| (&*t, *p, b)));
                let name = format!("send {} records", ids.len());
                match me.call(name, *cancel, send).await {
                    Some(result) => {
                        o.waiting.extend(ids);
                        result.is_ok()
                    }
                    None => {
                        ids.into_iter().for_each(|id| me.add(What::Unknown(id)));
                        true
                    }
                }
            }
            Do::Flush => match me.call("flush".into(), *cancel, o.producer.flush()).await {
                Some(Ok(())) => {
                    acknowledge(me, &mut o.waiting);
                    true
                }
                Some(Err(_)) => false,
                None => true,
            },
            Do::End { commit, again } => match o.txn {
                None => true,
                Some(txn) => {
                    let mut result = end(me, o, txn, *commit, *cancel).await;
                    if result.is_none() && *again {
                        result = end(me, o, txn, *commit, None).await;
                    }
                    o.txn = None;
                    match result {
                        Some(true) => {
                            acknowledge(me, &mut o.waiting);
                            true
                        }
                        Some(false) => false,
                        None => {
                            // Nobody knows what has become of it.
                            o.waiting.clear();
                            open = None;
                            continue;
                        }
                    }
                }
            },
            Do::Pause(_) | Do::Reopen => true,
        };
        if !is_fine {
            // After an error, there has to be a new one.
            let gone = open.take().expect("it was there");
            (gone.waiting.into_iter()).for_each(|id| me.add(What::Refused(id)));
            drop(gone.producer);
        }
    }
    forget(me, &mut open);
}

fn acknowledge(me: &Me, waiting: &mut Vec<Id>) {
    (waiting.drain(..)).for_each(|id| me.add(What::Acked(id, None)));
}

/// Drops a producer without asking what has become of its records.
fn forget(me: &Me, open: &mut Option<Open>) {
    if let Some(o) = open.take() {
        o.waiting
            .into_iter()
            .for_each(|id| me.add(What::Unknown(id)));
    }
}

/// `None` if it was cancelled.
async fn end(me: &Me, o: &mut Open, txn: u64, commit: bool, cancel: Option<u32>) -> Option<bool> {
    me.add(What::End {
        txn,
        commit,
        offsets: Vec::new(),
    });
    let (name, ends) = match commit {
        true => ("commit", Either::Left(o.producer.commit("", &[]))),
        false => ("abort", Either::Right(o.producer.abort())),
    };
    let result = me.call(name.into(), cancel, ends).await;
    me.add(What::Ended {
        txn,
        commit,
        outcome: outcome(&result),
    });
    result.map(|r| r.is_ok())
}

pub(super) async fn reader(me: &Me, plan: &Reader) {
    let client = me.connect().await;
    let fetcher = me.fetcher(&client, &plan.fetch, plan.committed);
    let parts = 0..me.w.plan.topics[usize::from(plan.topic)];
    join_all(parts.map(|p| read(me, plan, &fetcher, Tp(plan.topic, p)))).await;
}

async fn read(me: &Me, plan: &Reader, fetcher: &Fetcher, from: Tp) {
    let mut ends = me.w.ends.subscribe();
    let (mut at, mut buf) = (0, Vec::new());
    loop {
        let reader = me.w.history.number();
        let mut stream = fetcher.subscribe(&topic(from.0), from.1, at);
        me.add(What::Subscribed {
            reader,
            group: None,
            from,
            offset: at,
            committed: plan.committed,
        });
        loop {
            if ends.borrow().as_ref().is_some_and(|ends| at >= ends[&from]) {
                me.add(What::Complete(reader));
                return;
            }
            let cancel = me.chance(plan.cancels).then(|| me.number(3));
            let chunk = tokio::select! {
                biased;
                chunk = polled(stream.recv(), cancel) => chunk,
                Ok(()) = ends.changed() => continue,
            };
            // Nothing may get lost by that.
            let Some(chunk) = chunk else {
                tokio::task::yield_now().await;
                continue;
            };
            let next = chunk.and_then(|chunk| {
                // Everything of a chunk can be read, or nothing.
                let mut all = Vec::new();
                for batch in chunk.batches()? {
                    for r in batch.records(&mut buf)? {
                        let r = r?;
                        if r.offset >= at {
                            all.push((r.offset, Content::id(r.key, r.value, Some(r.timestamp))));
                        }
                    }
                }
                for (offset, id) in all {
                    me.add(What::Read { reader, offset, id });
                }
                Ok(chunk.next_offset)
            });
            match next {
                Ok(next) => at = next,
                Err(e) => {
                    me.failed("read", &e);
                    sleep(Duration::from_millis(100)).await;
                    break;
                }
            }
            if me.chance(plan.pauses) {
                sleep(Duration::from_millis(me.number(1000).into())).await;
            }
            if me.chance(plan.subscribes_again) {
                break;
            }
        }
    }
}

/// Gives each member its share, and tells the member what it has got.
struct Share {
    me: Me,
    group: String,
    from: u8,
    parts: i32,
    assigned: watch::Sender<Vec<i32>>,
}

impl Assignor for Share {
    fn metadata(&mut self) -> Bytes {
        Bytes::new()
    }

    /// First the generation, and then the partitions.
    fn assign(&mut self, members: &[(String, Bytes)]) -> Vec<(String, Bytes)> {
        let generation = self.me.w.history.number();
        let share = |i: usize| {
            let mine = (0..self.parts).filter(|p| *p as usize % members.len() == i);
            let numbers = [generation as i64].into_iter().chain(mine.map(i64::from));
            numbers
                .flat_map(i64::to_be_bytes)
                .collect::<Vec<u8>>()
                .into()
        };
        let all = members.iter().enumerate();
        all.map(|(i, (name, _))| (name.clone(), share(i))).collect()
    }

    fn assigned(&mut self, assignment: Option<Bytes>) {
        let bytes = assignment.unwrap_or_default();
        let numbers = bytes.as_chunks::<8>().0.iter();
        let mut numbers = numbers.map(|n| i64::from_be_bytes(*n));
        let generation = numbers.next().unwrap_or(0) as u64;
        let parts: Vec<i32> = numbers.map(|p| p as i32).collect();
        if generation > 0 {
            self.me.add(What::Assigned {
                group: self.group.clone(),
                generation,
                parts: parts.iter().map(|p| Tp(self.from, *p)).collect(),
            });
        }
        self.assigned.send_replace(parts);
    }
}

pub(super) async fn worker(me: &Me, plan: &Worker, at: &AtomicUsize) {
    let client = me.connect().await;
    let fetcher = Arc::new(me.fetcher(&client, &plan.fetch, true));
    let mut processed = me.w.processed.subscribe();
    loop {
        let shift = plan.shifts.get(at.fetch_add(1, Relaxed));
        let (stay, away) = shift.map_or((u32::MAX, 0), |s| *s);
        let (stop, stopped) = watch::channel(false);
        let member = tokio::spawn(member(
            me.clone(),
            plan.clone(),
            client.clone(),
            fetcher.clone(),
            stopped,
        ));
        // If this process is killed, everything ends that belongs to it.
        let mut member = AbortOnDrop(member);
        tokio::select! {
            biased;
            Ok(_) = processed.wait_for(|p| *p) => {}
            () = sleep(Duration::from_millis(stay.into())) => {}
        }
        stop.send_replace(true);
        // A panic is noted elsewhere.
        let _ = (&mut member.0).await;
        if *processed.borrow() {
            return;
        }
        tokio::select! {
            biased;
            Ok(_) = processed.wait_for(|p| *p) => return,
            () = sleep(Duration::from_millis(away.into())) => {}
        }
    }
}

/// Joins the group and does what it is given, until it has to stop.
async fn member(
    me: Me,
    plan: Worker,
    client: Client,
    fetcher: Arc<Fetcher>,
    mut stop: watch::Receiver<bool>,
) {
    let (assigned, mut parts) = watch::channel(Vec::new());
    let group = group_name(plan.group);
    let config = GroupConfig {
        group: group.clone(),
        protocol: "share".into(),
        instance_id: plan.is_static.then(|| format!("instance-{}", me.name)),
        session_timeout: Duration::from_millis(plan.session_ms.into()),
        rebalance_timeout: Duration::from_millis(plan.session_ms.into()),
        check: Arc::new(Notify::new()),
    };
    let joined = async {
        while !*stop.borrow() {
            let share = Share {
                me: me.clone(),
                group: group.clone(),
                from: plan.from,
                parts: me.w.plan.topics[usize::from(plan.from)],
                assigned: assigned.clone(),
            };
            let ended = group::run(client.clone(), config.clone(), share, stop.clone()).await;
            if let Err(e) = ended {
                me.failed("group", &e);
                tokio::select! {
                    biased;
                    Ok(_) = stop.wait_for(|s| *s) => {}
                    () = sleep(Duration::from_millis(500)) => {}
                }
            }
        }
    };
    let working = async {
        let mut tasks: BTreeMap<i32, AbortOnDrop> = BTreeMap::new();
        loop {
            let mine = parts.borrow_and_update().clone();
            tasks.retain(|p, _| mine.contains(p));
            for p in mine {
                tasks.entry(p).or_insert_with(|| {
                    let work = work(me.clone(), plan.clone(), client.clone(), fetcher.clone(), p);
                    AbortOnDrop(tokio::spawn(work))
                });
            }
            if parts.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    };
    tokio::select! {
        biased;
        () = joined => {}
        () = working => {}
    }
}

/// Writes a result for each record of a partition.
async fn work(me: Me, plan: Worker, client: Client, fetcher: Arc<Fetcher>, p: i32) {
    loop {
        if let Err(e) = try_work(&me, &plan, &client, &fetcher, p).await {
            me.failed("work", &e);
        }
        sleep(Duration::from_millis(100)).await;
    }
}

async fn try_work(
    me: &Me,
    plan: &Worker,
    client: &Client,
    fetcher: &Fetcher,
    p: i32,
) -> Result<()> {
    let (group, input) = (group_name(plan.group), topic(plan.from));
    let (from, to) = (Tp(plan.from, p), Tp(plan.to, p));
    let id = format!("{group}-{p}");
    let limit = Duration::from_millis(plan.timeout_ms.into());
    let new = BatchProducer::transactional(client.clone(), &id, limit, KafkaCompression::None);
    let mut producer = me.sure("new producer", new).await?;
    me.sure("clear offsets", producer.clear_offsets(&group))
        .await?;
    let of = [(input.as_str(), p)];
    let offsets = client.committed_offsets(&group, &of);
    let offsets = me.sure("committed offsets", offsets).await?;
    let mut at = offsets.values().next().map_or(0, |o| o.offset);
    let (reader, number) = (me.w.history.number(), me.w.history.number());
    let mut stream = fetcher.subscribe(&input, p, at);
    me.add(What::Subscribed {
        reader,
        group: Some(group.clone()),
        from,
        offset: at,
        committed: true,
    });
    let results: Topic = topic(plan.to).into();
    let mut buf = Vec::new();
    loop {
        let chunk = stream.recv().await?;
        let mut ids = Vec::new();
        for batch in chunk.batches()? {
            for r in batch.records(&mut buf)? {
                let r = r?;
                if r.offset >= at {
                    let id = Content::id(r.key, r.value, Some(r.timestamp));
                    ids.push((r.offset, id));
                }
            }
        }
        let txn = me.w.history.number();
        let mut b = BatchBuilder::default();
        for (offset, source) in ids {
            me.add(What::Read {
                reader,
                offset,
                id: source,
            });
            let id = me.w.history.number();
            push(&mut b, id, 0);
            me.add(What::Write {
                producer: number,
                txn: Some(txn),
                to,
                id,
                source,
            });
        }
        at = chunk.next_offset;
        let send = producer.send([(&results, p, &mut b)]);
        me.sure("send results", send).await?;
        me.add(What::End {
            txn,
            commit: true,
            offsets: vec![(group.clone(), from, at)],
        });
        let offsets = [OffsetCommit {
            topic: &input,
            partition: p,
            offset: at,
            metadata: "",
        }];
        let result = me
            .sure("commit results", producer.commit(&group, &offsets))
            .await;
        me.add(What::Ended {
            txn,
            commit: true,
            outcome: outcome(&Some(
                result.as_ref().map(|_| ()).map_err(|_| Error::Closed),
            )),
        });
        result?;
    }
}
