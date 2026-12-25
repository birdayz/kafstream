//! Random interleavings of several owners of one task, against the real database code.
//!
//! The steps are those of the model in `proofs/KStreams/Protocol.lean`, with the same names. An owner can
//! stop for any time between two steps, which is where the problems are: another one takes over, and then
//! the first one continues. Kafka is replaced by a struct that behaves as the model assumes.

use std::collections::BTreeMap;
use std::sync::Arc;

use kstreams::state::{Changes, DbOptions, FIRST_STORE, Reader, TaskDb, store_key};
use slatedb::db_cache::foyer::FoyerCache;
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;

const KEYS: u64 = 5;

/// The committed offset, the number of the checkpoint, and who may commit.
#[derive(Default)]
struct Kafka {
    offset: u64,
    epoch: u64,
    producer: u64,
    /// One entry per input record that is part of the committed output.
    output: Vec<u64>,
    /// Offset of each checkpoint.
    bounds: Vec<u64>,
}

type State = BTreeMap<u64, u64>;

/// The input is the record numbers. Each one is added to one of a few keys, and some delete a key.
fn process(state: &mut State, record: u64) -> u64 {
    let key = record * 7 % KEYS;
    if record % 11 == 10 {
        state.remove(&key);
    } else {
        *state.entry(key).or_default() += record + 1;
    }
    key
}

/// What the state has to be after the first `n` records.
fn expected(n: u64) -> State {
    let mut state = State::new();
    for r in 0..n {
        process(&mut state, r);
    }
    state
}

enum Phase {
    /// Nothing done yet.
    New,
    Opened,
    HasProducer,
    /// Offset and checkpoint, as read from Kafka.
    HasOffset(u64, u64),
    Running,
    Staged,
}

struct Owner {
    id: u64,
    phase: Phase,
    db: Option<TaskDb>,
    writer: u64,
    producer: u64,
    position: u64,
    epoch: u64,
    state: State,
    dirty: Vec<u64>,
    unapplied: Vec<u64>,
    output: Vec<u64>,
}

impl Owner {
    fn new(id: u64) -> Self {
        Owner {
            id,
            phase: Phase::New,
            db: None,
            writer: 0,
            producer: 0,
            position: 0,
            epoch: 0,
            state: State::new(),
            dirty: Vec::new(),
            unapplied: Vec::new(),
            output: Vec::new(),
        }
    }

    fn changes(&self, keys: &[u64]) -> Changes {
        let mut changes = Changes::default();
        for k in keys {
            changes.push(FIRST_STORE, &k.to_be_bytes(), self.state.get(k));
        }
        changes
    }
}

struct World {
    kafka: Kafka,
    /// Number of times the database was opened. Only the last one can still write.
    writer: u64,
    store: Arc<dyn ObjectStore>,
    /// Open the database first, then take the producer. The other order is wrong.
    database_first: bool,
    /// What happened so far, to explain a failure.
    trace: Vec<String>,
}

impl World {
    async fn open(&mut self, owner: &mut Owner) {
        let options = DbOptions {
            background: tokio::runtime::Handle::current(),
            block_cache: Arc::new(FoyerCache::new()),
            block_cache_id: 0,
            world: kstreams::runtime::World::real(),
        };
        let db = TaskDb::open("db", self.store.clone(), options).await;
        owner.db = Some(db.unwrap());
        self.writer += 1;
        owner.writer = self.writer;
        self.trace.push(format!("{}: open", owner.id));
    }

    fn init_producer(&mut self, owner: &mut Owner) {
        self.kafka.producer += 1;
        owner.producer = self.kafka.producer;
        self.trace
            .push(format!("{}: init producer {}", owner.id, owner.producer));
    }

    /// One step of an owner. An error means that the owner gives up, as a task does.
    async fn step(&mut self, owner: &mut Owner, random: &mut fastrand::Rng) -> Result<(), String> {
        let error = |e: anyhow::Error| format!("{e:#}");
        owner.phase = match owner.phase {
            Phase::New if self.database_first => {
                self.open(owner).await;
                Phase::Opened
            }
            Phase::Opened | Phase::New => {
                self.init_producer(owner);
                Phase::HasProducer
            }
            Phase::HasProducer => Phase::HasOffset(self.kafka.offset, self.kafka.epoch),
            Phase::HasOffset(offset, epoch) => {
                if !self.database_first {
                    self.open(owner).await;
                }
                let db = owner.db.clone().unwrap();
                let recovered = db.recover(epoch).await;
                self.trace
                    .push(format!("{}: recover {epoch}: {recovered:?}", owner.id));
                recovered.map_err(error)?;
                for k in 0..KEYS {
                    let value = db.get(&store_key(FIRST_STORE, &k.to_be_bytes())).await;
                    if let Some(v) = value.map_err(error)? {
                        owner.state.insert(k, kstreams::Value::read(&v).unwrap());
                    }
                }
                (owner.position, owner.epoch) = (offset, epoch);
                // Whoever can still write to the database has the right state. The others may not, because
                // they do not see what the last one has written, but they cannot commit anything.
                if self.database_first && owner.writer == self.writer {
                    let offset = self.kafka.offset;
                    let want = expected(offset);
                    if owner.state != want {
                        let got = &owner.state;
                        return Err(format!("WRONG STATE at {offset}: {got:?}, not {want:?}"));
                    }
                }
                Phase::Running
            }
            Phase::Running if random.u8(..3) > 0 => {
                let key = process(&mut owner.state, owner.position);
                if !owner.dirty.contains(&key) {
                    owner.dirty.push(key);
                }
                owner.output.push(owner.position);
                owner.position += 1;
                Phase::Running
            }
            Phase::Running => {
                owner.epoch += 1;
                let changes = owner.changes(&owner.dirty).freeze();
                let dirty = std::mem::take(&mut owner.dirty);
                owner.unapplied.extend(dirty);
                let db = owner.db.as_ref().unwrap();
                let staged = db.stage(owner.epoch, &changes).await;
                let (id, epoch, at) = (owner.id, owner.epoch, owner.position);
                self.trace
                    .push(format!("{id}: stage {epoch} at {at}: {}", staged.is_ok()));
                staged.map_err(error)?;
                Phase::Staged
            }
            Phase::Staged => {
                if owner.producer != self.kafka.producer {
                    return Err("the producer is fenced".into());
                }
                self.trace
                    .push(format!("{}: commit {}", owner.id, owner.epoch));
                self.kafka.offset = owner.position;
                self.kafka.epoch = owner.epoch;
                self.kafka.output.append(&mut owner.output);
                self.kafka.bounds.push(owner.position);
                if random.bool() {
                    let mut keys = std::mem::take(&mut owner.unapplied);
                    keys.sort();
                    keys.dedup();
                    let all = owner.changes(&keys).freeze();
                    let applied = owner.db.as_ref().unwrap().apply(owner.epoch, &all).await;
                    let (id, epoch, ok) = (owner.id, owner.epoch, applied.is_ok());
                    self.trace
                        .push(format!("{id}: apply {epoch} {keys:?}: {ok}"));
                    applied.map_err(error)?;
                }
                Phase::Running
            }
        };
        Ok(())
    }

    /// Everybody is gone, and a new owner starts: does it find the state that belongs to the offset?
    async fn check_takeover(&mut self) -> Result<(), String> {
        let mut owner = Owner::new(0);
        self.open(&mut owner).await;
        let db = owner.db.unwrap();
        let error = |e: anyhow::Error| format!("LOST STATE: {e:#}");
        db.recover(self.kafka.epoch).await.map_err(error)?;
        let mut state = State::new();
        for k in 0..KEYS {
            let value = db.get(&store_key(FIRST_STORE, &k.to_be_bytes())).await;
            if let Some(v) = value.map_err(error)? {
                state.insert(k, kstreams::Value::read(&v).unwrap());
            }
        }
        let (at, want) = (self.kafka.offset, expected(self.kafka.offset));
        if state != want {
            return Err(format!("LOST STATE at {at}: {state:?}, not {want:?}"));
        }
        Ok(())
    }

    /// Committed output has each record once, and readers see the state of a committed checkpoint.
    async fn check(&self) -> Result<(), String> {
        let kafka = &self.kafka;
        if !kafka.output.iter().copied().eq(0..kafka.offset) {
            return Err(format!(
                "WRONG OUTPUT up to {}: {:?}",
                kafka.offset, kafka.output
            ));
        }
        let Ok(reader) = Reader::open("db", self.store.clone()).await else {
            return Ok(()); // no database yet
        };
        let epoch = reader.epoch();
        if epoch > kafka.epoch || epoch + 1 < kafka.epoch {
            return Err(format!(
                "READER at checkpoint {epoch}, committed is {}",
                kafka.epoch
            ));
        }
        let offset = if epoch == 0 {
            0
        } else {
            kafka.bounds[epoch as usize - 1]
        };
        let mut got = State::new();
        let mut scan = reader
            .scan(FIRST_STORE, b"")
            .await
            .map_err(|e| e.to_string())?;
        while let Some((k, v)) = scan.next().await.map_err(|e| e.to_string())? {
            let key = u64::from_be_bytes(k[..].try_into().unwrap());
            got.insert(key, kstreams::Value::read(&v).unwrap());
        }
        if got != expected(offset) {
            return Err(format!(
                "READER sees {got:?} at {offset}, not {:?}",
                expected(offset)
            ));
        }
        Ok(())
    }
}

/// Returns the first violation, and how many checkpoints were committed.
async fn simulate(seed: u64, database_first: bool) -> (Result<(), String>, u64) {
    let mut random = fastrand::Rng::with_seed(seed);
    let store = Arc::new(InMemory::new());
    let mut world = World {
        kafka: Kafka::default(),
        writer: 0,
        store,
        database_first,
        trace: Vec::new(),
    };
    let mut owners: Vec<Owner> = Vec::new();
    let mut count = 0;
    for _ in 0..80 {
        if owners.is_empty() || owners.len() < 3 && random.u8(..12) == 0 {
            count += 1;
            owners.push(Owner::new(count));
        }
        // One owner makes several steps in a row, while the others stand still.
        let i = random.usize(..owners.len());
        for _ in 0..random.u8(1..8) {
            match world.step(&mut owners[i], &mut random).await {
                Ok(()) => {}
                Err(e) if e.starts_with("WRONG") => {
                    return (
                        Err(format!("{e}\n  {}", world.trace.join("\n  "))),
                        world.kafka.epoch,
                    );
                }
                Err(_) => {
                    owners.swap_remove(i);
                    break;
                }
            }
        }
        // A crash: nothing gets flushed or closed.
        if !owners.is_empty() && random.u8(..12) == 0 {
            let owner = owners.swap_remove(random.usize(..owners.len()));
            world.trace.push(format!("{}: crash", owner.id));
        }
        if random.u8(..4) == 0
            && let Err(e) = world.check().await
        {
            return (
                Err(format!("{e}\n  {}", world.trace.join("\n  "))),
                world.kafka.epoch,
            );
        }
    }
    let mut result = world.check().await;
    if result.is_ok() {
        result = world.check_takeover().await;
    }
    let trace = world.trace.join("\n  ");
    (
        result.map_err(|e| format!("{e}\n  {trace}")),
        world.kafka.epoch,
    )
}

fn runs() -> u64 {
    std::env::var("RUNS").map_or(200, |r| r.parse().unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn exactly_once_in_every_interleaving() {
    let mut checkpoints = 0;
    for seed in 0..runs() {
        let (result, epoch) = simulate(seed, true).await;
        if let Err(e) = result {
            panic!("seed {seed}: {e}");
        }
        checkpoints += epoch;
    }
    println!("{checkpoints} checkpoints");
    assert!(checkpoints > runs());
}

/// The simulation is able to find the problem that the order of the first steps is about.
#[tokio::test(flavor = "multi_thread")]
async fn taking_the_producer_first_loses_state() {
    let mut found = Vec::new();
    for seed in 0..runs() {
        if let (Err(e), _) = simulate(seed, false).await {
            println!("seed {seed}: {}", e.lines().next().unwrap_or_default());
            found.push(seed);
        }
    }
    assert!(!found.is_empty());
}
