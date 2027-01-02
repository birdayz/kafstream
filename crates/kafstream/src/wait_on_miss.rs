//! Wait for a table value on a stream–table join miss (J-14 to J-16).

use std::marker::PhantomData;

use anyhow::{Context as _, ensure};
use bytes::{Buf, BufMut, BytesMut};

use crate::aggregate::take_with_len;
use crate::{
    Context, Headers, JoinTarget, Key, Map, PartitionOf, Processor, Record, Result, State, Stores,
    Stream, Table, TickContext, Timestamp, Value, ValueSchema,
};

/// A table borrowed for one [`Stream::join`] that keeps unmatched records.
#[must_use = "pass this to Stream::join"]
pub struct WaitOnMiss<'a, 't, K, T> {
    table: &'a Table<'t, K, T>,
    name: &'a str,
}

impl<'t, K: Key + Clone, T: Value + Clone> Table<'t, K, T> {
    /// Keep unmatched records for this [`Stream::join`] until the first non-deleting table
    /// change for their key. No further stream input is needed. Other joins are unaffected.
    ///
    /// `name` identifies the durable queue. A new name starts empty and leaves any records in
    /// the old queue behind. Both values must implement the default [`Value`] codec. Project
    /// borrowed inputs to an owned value before waiting. All sources of this task
    /// must use the Java partitioner, even when both sides come from one topic. The task checks
    /// each keyed input before processing it. Ticks cannot send the `()` key schema, so a
    /// waiting join rejects it at startup. For a single shared key, use `0u64` instead.
    ///
    /// Records keep their order per key, timestamp and headers. A miss can hold up later records
    /// of its key indefinitely. Other keys and task time continue. Released records may already
    /// be past the retention period of output and repartition topics. A downstream window or
    /// interval join counts late drops but cannot dead-letter them when released on a tick:
    /// there is no raw input record.
    ///
    /// Under `Skip` or `DeadLetters`, an error on an earlier branch can skip a table update.
    /// Only changes that reach this join count. Header names on queued records must be valid UTF-8.
    ///
    /// ```
    /// # use kafstream::{Topic, Topology, testing::TestDriver};
    /// # const PAYMENTS: Topic<String, u64> = Topic::new("payments");
    /// # const ORDERS: Topic<String, u64> = Topic::new("orders");
    /// # const PAID: Topic<String, bool> = Topic::new("paid");
    /// let t = Topology::new("app");
    /// let orders = t.table("orders", ORDERS);
    /// let payments = t.stream(PAYMENTS);
    /// let reconcile = |payment, order: &u64| payment == *order;
    /// payments.join(orders.wait_on_miss("pending"), reconcile).to(PAID);
    /// let mut app = TestDriver::new(t);
    /// app.send(PAYMENTS, "a", 500u64);
    /// assert!(app.received(PAID).is_empty());
    /// app.send(ORDERS, "a", 500u64);
    /// assert_eq!(app.received(PAID), [("a".into(), true)]);
    /// ```
    pub fn wait_on_miss<'a>(&'a self, name: &'a str) -> WaitOnMiss<'a, 't, K, T> {
        WaitOnMiss { table: self, name }
    }
}

impl<'t, K: Key + Clone, V: Value, T: Value + Clone> JoinTarget<'t, K, V, T>
    for WaitOnMiss<'_, 't, K, T>
{
    fn join_stream<W: Send + 'static>(
        self,
        stream: Stream<'t, K, V>,
        f: impl Fn(V, &T) -> W + Send + Sync + 'static,
    ) -> Stream<'t, K, W> {
        if K::schema() == <() as Key>::schema() {
            stream.problem(format!(
                "wait_on_miss({:?}) at {}: ticks need a key; use a constant key such as `0u64` instead of `()`",
                self.name,
                std::panic::Location::caller()
            ));
        }
        stream
            .left_join(self.table, |v, t| Input::Record(v, t.cloned()))
            .merge(self.table.changes().map(Input::Update))
            .process_as(self.name, Resolve(PhantomData))
            .map(move |(v, t)| f(v, &t))
    }
}

enum Input<V, T> {
    Record(V, Option<T>),
    Update(T),
}

struct Resolve<K, V, T>(PhantomData<(K, V, T)>);

#[derive(Stores)]
struct Queue<K: Key, V: Value, T: Value> {
    #[store(per_partition, new)]
    positions: Map<K, Positions>,
    #[store(per_partition, new)]
    entries: Map<(K, u64), Pending<V>>,
    #[store(per_partition, new)]
    matches: Map<(K, u64), Matched<T>>,
    #[store(per_partition, wake, new)]
    ready: Map<(u64, K), bool>,
    #[store(per_partition, new)]
    turn: State<u64>,
}

/// [first, bound) can leave. If bound < end, bound is the first blank and also the
/// match ID shared by all blanks until the next update. Supplied values use their own ID.
#[derive(Default, Clone, Copy)]
struct Positions {
    first: u64,
    bound: u64,
    end: u64,
    last_missing: u64,
}

impl<K: Key + Clone, V: Value, T: Value + Clone> Processor for Resolve<K, V, T> {
    type Key = K;
    type In<'a> = Input<V, T>;
    type Out = (V, T);
    type State = Queue<K, V, T>;

    async fn process(
        &self,
        q: &mut Self::State,
        record: Record<K, Self::In<'_>>,
        cx: &mut Context<'_, Self::Out>,
    ) -> Result<()> {
        let key = record.key().clone();
        let mut p = q.positions.get(&key).await.copied().unwrap_or_default();
        let was_ready = p.first < p.bound;
        match record.value {
            Input::Update(t) => {
                if p.bound == p.end {
                    return Ok(());
                }
                q.matches.put(
                    &(key.clone(), p.bound),
                    Matched {
                        value: t,
                        end: p.last_missing + 1,
                    },
                );
                p.bound = p.end;
            }
            Input::Record(v, Some(t)) if p.first == p.end => {
                cx.send((v, t)).await;
                return Ok(());
            }
            Input::Record(value, supplied) => {
                // Header iteration stops at a non-UTF-8 name. Never persist a count that
                // would make the next reader interpret the value as another header.
                ensure!(
                    record.headers.iter_nullable().count() == record.headers.len(),
                    "invalid header name on queued record"
                );
                let n = p.end;
                p.end = n.checked_add(1).expect("match sequence exhausted");
                let id = if let Some(t) = supplied {
                    q.matches.put(
                        &(key.clone(), n),
                        Matched {
                            value: t,
                            end: p.end,
                        },
                    );
                    if p.bound == n {
                        p.bound = p.end;
                    }
                    n
                } else {
                    p.last_missing = n;
                    p.bound
                };
                q.entries.put(
                    &(key.clone(), n),
                    Pending {
                        id,
                        value,
                        timestamp: record.timestamp.as_millis(),
                        headers: record.headers,
                    },
                );
            }
        }
        q.positions.put(&key, p);
        if !was_ready && p.first < p.bound {
            q.ready.put(&(q.turn.unwrap_or_default(), key), true);
        }
        Ok(())
    }

    async fn on_tick(
        &self,
        q: &mut PartitionOf<Self::State>,
        cx: &mut TickContext<'_, K, Self::Out>,
    ) -> Result<()> {
        let mut left = cx.round();
        let mut tickets = q.ready.drain(..);
        while let Some(((_, key), _)) = tickets.next().await {
            if left == cx.round() {
                let turn = q.turn.get_or_insert_default();
                *turn = turn.checked_add(1).context("match turn exhausted")?;
            }
            let mut p = *q
                .positions
                .get(&key)
                .await
                .context("no queue for ready key")?;
            ensure!(p.first < p.bound, "empty ready queue");
            let through = p.bound.min(p.first.saturating_add(left as u64));
            let mut records = q
                .entries
                .drain((key.clone(), p.first)..(key.clone(), through));
            while let Some(((_, n), item)) = records.next().await {
                ensure!(n == p.first, "gap in match queue");
                let id = (key.clone(), item.id);
                let matched = q.matches.get(&id).await.context("missing first match")?;
                ensure!(
                    n < matched.end && matched.end <= p.bound,
                    "invalid match boundary"
                );
                let mut out = Record::new(key.clone(), (item.value, matched.value.clone()))
                    .at(Timestamp::from_millis(item.timestamp));
                out.headers = item.headers;
                cx.send_record(out).await;
                p.first += 1;
                left -= 1;
                if p.first == matched.end {
                    q.matches.remove(&id);
                }
            }
            ensure!(p.first == through, "missing queued record");
            if p.first == p.end {
                q.positions.remove(&key);
            } else {
                q.positions.put(&key, p);
            }
            if left == 0 {
                drop(tickets);
                if p.first < p.bound {
                    q.ready.put(&(q.turn.unwrap_or_default(), key), true);
                }
                cx.again();
                break;
            }
        }
        Ok(())
    }
}

impl Value for Positions {
    fn write(&self, out: &mut BytesMut) {
        out.put_u64(self.first);
        out.put_u64(self.bound);
        out.put_u64(self.end);
        out.put_u64(self.last_missing);
    }

    fn read(mut bytes: &[u8]) -> Result<Self> {
        ensure!(bytes.len() == 32, "invalid match queue positions");
        let p = Self {
            first: bytes.get_u64(),
            bound: bytes.get_u64(),
            end: bytes.get_u64(),
            last_missing: bytes.get_u64(),
        };
        ensure!(
            p.first <= p.bound
                && p.bound <= p.end
                && (p.bound == p.end || (p.bound..p.end).contains(&p.last_missing)),
            "invalid match queue order"
        );
        Ok(p)
    }

    fn schema() -> ValueSchema {
        ValueSchema::Numbers(
            ["first", "bound", "end", "last_missing"]
                .map(|name| (name.into(), "u64".into()))
                .into(),
        )
    }
}

struct Matched<T> {
    value: T,
    end: u64,
}

impl<T: Value> Value for Matched<T> {
    fn write(&self, out: &mut BytesMut) {
        self.value.write(out);
        out.put_u64(self.end);
    }
    fn read(bytes: &[u8]) -> Result<Self> {
        let (end, bytes) = match_of(bytes)?;
        Ok(Self {
            value: T::read(bytes)?,
            end,
        })
    }
    fn schema() -> ValueSchema {
        ValueSchema::Matched(Box::new(T::schema()))
    }
}

struct Pending<V> {
    id: u64,
    timestamp: i64,
    headers: Headers,
    value: V,
}

impl<V: Value> Value for Pending<V> {
    fn write(&self, out: &mut BytesMut) {
        out.put_u64(self.id);
        out.put_i64(self.timestamp);
        out.put_u32(self.headers.len() as u32);
        for (name, value) in self.headers.iter_nullable() {
            out.put_u32(name.len() as u32);
            out.extend_from_slice(name.as_bytes());
            match value {
                None => out.put_u32(u32::MAX),
                Some(v) => {
                    out.put_u32(v.len() as u32);
                    out.extend_from_slice(v);
                }
            }
        }
        self.value.write(out);
    }

    fn read(bytes: &[u8]) -> Result<Self> {
        let (id, timestamp, headers, bytes) = pending_of(bytes)?;
        Ok(Self {
            id,
            timestamp,
            headers,
            value: V::read(bytes)?,
        })
    }

    fn schema() -> ValueSchema {
        ValueSchema::Pending(Box::new(V::schema()))
    }
}

/// The match ID, original timestamp, ordered headers and bytes of the stream value.
pub fn pending_of(mut bytes: &[u8]) -> Result<(u64, i64, Headers, &[u8])> {
    let id = bytes.try_get_u64()?;
    let timestamp = bytes.try_get_i64()?;
    let mut headers = Headers::new();
    for _ in 0..bytes.try_get_u32()? {
        let name = std::str::from_utf8(take_with_len(&mut bytes)?)?;
        let value = if bytes.starts_with(&u32::MAX.to_be_bytes()) {
            bytes.advance(4);
            None
        } else {
            Some(take_with_len(&mut bytes)?)
        };
        headers.append_nullable(name, value);
    }
    Ok((id, timestamp, headers, bytes))
}

/// The exclusive end of a matched range and its value.
pub fn match_of(bytes: &[u8]) -> Result<(u64, &[u8])> {
    let (value, end) = bytes.split_last_chunk().context("missing match boundary")?;
    Ok((u64::from_be_bytes(*end), value))
}
