//! Taking back early results for readers that do not look at the markers of transactions (O-46).

use std::collections::BTreeSet;
use std::time::Duration;

use bytes::Bytes;
use kafka_client::Client;
use kafka_client::client::{EARLIEST, LATEST};
use kafka_client::fetcher::Fetcher;
use kafka_client::records::Fate;
use tokio::time::Instant;

use crate::Result;

/// So long has the broker to answer that there is nothing at an offset. Right after a transaction, it may not know its end
/// yet.
const NOTHING_THERE: Duration = Duration::from_secs(5);

/// The keys of all records after the last committed one. Nobody else writes to the partition, and nothing is open.
pub(crate) async fn taken_back(
    client: &Client,
    fetcher: &Fetcher,
    topic: &str,
    partition: i32,
) -> Result<BTreeSet<Bytes>> {
    let end = client.list_offset(topic, partition, LATEST, true).await?;
    let start = client.list_offset(topic, partition, EARLIEST, true).await?;
    let mut keys = BTreeSet::new();
    if start >= end {
        return Ok(keys);
    }
    // Usually the last entry is the commit of the last checkpoint. Kafka cannot read backwards, so look further back and
    // further.
    let mut back = 1;
    loop {
        let from = start.max(end - back);
        let found = read(fetcher, topic, partition, from, end, &mut keys).await?;
        if found || from == start {
            return Ok(keys);
        }
        back = back.saturating_mul(16);
    }
}

/// Returns whether there is something committed. `keys` are those after that.
async fn read(
    fetcher: &Fetcher,
    topic: &str,
    partition: i32,
    from: i64,
    end: i64,
    keys: &mut BTreeSet<Bytes>,
) -> Result<bool> {
    keys.clear();
    let mut stream = fetcher.subscribe(topic, partition, from);
    let (mut found, mut buf) = (false, Vec::new());
    let mut next = from;
    let mut empty: Option<Instant> = None;
    while next < end {
        let Some(fetched) = stream.recv_or_nothing().await else {
            // Only answers count. It once gave up while the broker was away, and nothing was repaired.
            if empty.get_or_insert_with(Instant::now).elapsed() >= NOTHING_THERE {
                break;
            }
            continue;
        };
        let fetched = fetched?;
        empty = None;
        next = fetched.next_offset;
        for (batch, fate) in fetched.fates()? {
            match fate {
                Fate::Committed | Fate::End(true) => {
                    keys.clear();
                    found = true;
                }
                Fate::End(false) => {}
                Fate::Aborted => {
                    for r in batch.records(&mut buf)? {
                        keys.extend(r?.key.map(Bytes::copy_from_slice));
                    }
                }
            }
        }
    }
    Ok(found)
}
