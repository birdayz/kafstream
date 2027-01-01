//! Clients that use the general producer.

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use futures::future::Either;
use kafka_client::records::Headers;
use kafka_client::send::{Acks, Producer, ProducerConfig, Record, Sent};
use kafka_client::{Client, Error};
use tokio::task::JoinSet;
use tokio::time::sleep;

use super::{CODECS, Me, outcome, topic};
use crate::history::{Content, Id, What};
use crate::workload::{Do, Part, Records, Step};

struct Open {
    number: u64,
    producer: Producer,
    txn: Option<u64>,
    /// Wait for the results of records.
    results: JoinSet<()>,
}

fn config(me: &Me, plan: &Records) -> ProducerConfig {
    let ms = |ms: u32| Duration::from_millis(ms.into());
    ProducerConfig {
        acks: match plan.acks {
            0 => Acks::None,
            1 => Acks::Leader,
            _ => Acks::All,
        },
        enable_idempotence: Some(plan.idempotent),
        transactional_id: plan.transactional.then(|| format!("writer-{}", me.name)),
        transaction_timeout: ms(plan.timeout_ms),
        batch_size: plan.batch_size as usize,
        linger: ms(plan.linger_ms),
        buffer_memory: plan.buffer_memory as usize,
        max_block: ms(plan.max_block_ms),
        delivery_timeout: Some(ms(plan.delivery_timeout_ms)),
        max_in_flight_requests_per_connection: plan.in_flight as usize,
        compression: CODECS[usize::from(plan.codec) % CODECS.len()],
        ..ProducerConfig::default()
    }
}

pub(super) async fn records(me: &Me, plan: &Records, at: &AtomicUsize) {
    let client = me.connect().await;
    let mut open: Option<Open> = None;
    while let Some(Step { what, cancel }) = plan.steps.get(at.fetch_add(1, Relaxed)) {
        if let Do::Pause(ms) = what {
            sleep(Duration::from_millis((*ms).into())).await;
            continue;
        }
        if let Do::Reopen = what {
            leave(me, &mut open, *cancel).await;
            continue;
        }
        if open.is_none() {
            open = Some(new(me, plan, &client, *cancel).await);
        }
        let o = open.as_mut().expect("just opened");
        let is_usable = match what {
            Do::Send(parts) => send(me, plan, o, parts, *cancel).await,
            Do::Flush => {
                let flush = async {
                    o.producer.flush().await;
                    Ok(())
                };
                me.call("flush".into(), *cancel, flush).await;
                true
            }
            Do::End { commit, again } => end(me, o, *commit, *again, *cancel).await,
            Do::Pause(_) | Do::Reopen => true,
        };
        if !is_usable {
            leave(me, &mut open, None).await;
        }
    }
    leave(me, &mut open, None).await;
}

/// Tries until it works.
async fn new(me: &Me, plan: &Records, client: &Client, cancel: Option<u32>) -> Open {
    loop {
        let new = async { Producer::new(client.clone(), config(me, plan)) };
        let producer = me.sure("new producer", new).await;
        let producer = producer.expect("the settings are fine");
        me.w.inputs.observe(me.host(), producer.closed());
        let mut is_ready = !plan.transactional;
        for cancel in [cancel, None, None] {
            if is_ready {
                break;
            }
            // It can be asked again, if it was cancelled or took too long.
            let init = me.call(
                "init transactions".into(),
                cancel,
                producer.init_transactions(),
            );
            is_ready = matches!(init.await, Some(Ok(())));
        }
        if is_ready {
            let number = me.w.history.number();
            me.add(What::Producer {
                producer: number,
                once: plan.idempotent,
                // A copy that comes late is out of order.
                ordered: plan.idempotent || (plan.in_flight == 1 && !me.w.plan.can_be_late()),
                sure: plan.acks != 0,
            });
            return Open {
                number,
                producer,
                txn: None,
                results: JoinSet::new(),
            };
        }
        sleep(Duration::from_millis(100)).await;
    }
}

/// Each record has a result, no matter what becomes of the producer. With `cancel`, it is dropped, and otherwise closed.
async fn leave(me: &Me, open: &mut Option<Open>, cancel: Option<u32>) {
    let Some(mut o) = open.take() else { return };
    if let Some(ms) = cancel {
        let close = async {
            o.producer
                .close(Duration::from_millis(u64::from(ms) * 100))
                .await;
            Ok(())
        };
        let _ = me.sure("close", close).await;
    }
    drop(o.producer);
    let results = async {
        while o.results.join_next().await.is_some() {}
        Ok(())
    };
    let _ = me.sure("wait for results", results).await;
}

async fn wait_for(me: Me, sent: Vec<(Id, Sent)>) {
    for (id, sent) in sent {
        me.add(match sent.await {
            Ok(at) => What::Acked(id, at.offset),
            Err(_) => What::Refused(id),
        });
    }
}

/// Returns whether the producer can still be used.
async fn send(me: &Me, plan: &Records, o: &mut Open, parts: &[Part], cancel: Option<u32>) -> bool {
    if plan.transactional && o.txn.is_none() {
        if me.sure("begin", o.producer.begin()).await.is_err() {
            return false;
        }
        o.txn = Some(me.w.history.number());
    }
    let mut all = Vec::new();
    let mut left: Vec<(&Part, u8)> = parts.iter().map(|p| (p, p.count)).collect();
    // One of each in turn, so that batches of several partitions are open.
    while !left.is_empty() {
        left.rotate_left(1);
        let (part, n) = &mut left[0];
        if *n == 0 {
            left.remove(0);
            continue;
        }
        *n -= 1;
        let id = me.w.history.number();
        let c = Content::new(id, part.size);
        let name = topic(part.to.0);
        // Some choose the partition themselves, and the others leave it to the producer.
        let chosen = !plan.any_partition;
        let mut to = part.to;
        if !chosen {
            to.1 = -1;
        }
        me.add(What::Write {
            producer: o.number,
            txn: o.txn,
            to,
            id,
            source: None,
        });
        let mut headers = Headers::new();
        if id.is_multiple_of(5) {
            headers.insert("id", id.to_string());
        }
        let mut r = Record::new(&name)
            .value(&c.value)
            .timestamp(c.timestamp)
            .headers(&headers);
        if let Some(key) = &c.key {
            r = r.key(key);
        }
        if chosen {
            r = r.partition(part.to.1);
        }
        match me
            .call(format!("send {id}"), cancel, o.producer.send(r))
            .await
        {
            Some(Ok(sent)) => {
                me.add(What::Placed(id, sent.partition()));
                all.push((id, sent));
            }
            Some(Err(_)) => me.add(What::Refused(id)),
            None => me.add(What::Withdrawn(id)),
        }
    }
    o.results.spawn(wait_for(me.clone(), all));
    true
}

async fn end(me: &Me, o: &mut Open, commit: bool, again: bool, cancel: Option<u32>) -> bool {
    let Some(txn) = o.txn.take() else {
        return true;
    };
    let mut commit = commit;
    let mut cancel = cancel;
    for _ in 0..4 {
        me.add(What::End {
            txn,
            commit,
            offsets: Vec::new(),
        });
        let (name, ends) = match commit {
            true => ("commit", Either::Left(o.producer.commit())),
            false => ("abort", Either::Right(o.producer.abort())),
        };
        let result = me.call(name.into(), cancel.take(), ends).await;
        me.add(What::Ended {
            txn,
            commit,
            outcome: outcome(&result),
        });
        match result {
            Some(Ok(())) => return true,
            // The call goes on without us, and gets the same result when it is made again.
            None | Some(Err(Error::Expired(_))) if again => {}
            None | Some(Err(Error::Expired(_))) => return false,
            // Nothing but an abort is possible now.
            Some(Err(_)) if commit => commit = false,
            Some(Err(_)) => return false,
        }
    }
    false
}
