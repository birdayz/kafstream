//! Random interleavings of several owners of one task, against the real database code.
//!
//! The steps are those of the model in `proofs/KStreams/Wal.lean`. An owner can stop for any time between two steps,
//! which is where the problems are: another one takes over, and then the first one continues. Kafka is replaced by a
//! struct that behaves as the model assumes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use slatedb::db_cache::foyer::FoyerCache;
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::replay::{Claim, Committed, Recovered};
use crate::state::{Changes, DbOptions, FIRST_STORE, Reader, TaskDb, store_key};
use crate::wal::{Place, Wal};

const KEYS: u64 = 5;

/// The committed offset, the number of the checkpoint, and who may commit.
#[derive(Default)]
struct Kafka {
    offset: u64,
    /// Where the changes of the last checkpoints are, as the last commit says.
    committed: Committed,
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

/// A database that is being opened. It has locked out the owners before it, and waits for what Kafka says.
struct Opening {
    says: oneshot::Sender<Committed>,
    done: JoinHandle<crate::Result<(TaskDb, Recovered)>>,
}

impl Opening {
    async fn start(store: &Arc<dyn ObjectStore>) -> Self {
        let options = DbOptions {
            background: tokio::runtime::Handle::current(),
            block_cache: Arc::new(FoyerCache::new()),
            block_cache_id: 0,
            world: crate::world::World::real(),
            share: 1 << 30,
            codec: crate::Codec::Zstd,
            wal: Wal::alone(store.clone()),
        };
        let (asks, mut asked) = mpsc::unbounded_channel();
        let claim: Claim = Arc::new(move || {
            let (says, said) = oneshot::channel();
            asks.send(says).unwrap();
            Box::pin(async move { Ok(said.await?) })
        });
        let store = store.clone();
        let done = tokio::spawn(async move { TaskDb::open("db", store, options, claim).await });
        let says = asked.recv().await.expect("it asks before it fails");
        Opening { says, done }
    }

    async fn finish(self, committed: Committed) -> crate::Result<(TaskDb, Recovered)> {
        self.says.send(committed).unwrap();
        self.done.await?
    }
}

enum Phase {
    /// Nothing done yet.
    New,
    Opened,
    HasProducer,
    /// Offset and checkpoint, as read from Kafka.
    HasOffset(u64, Committed),
    Running,
    Staged,
}

struct Owner {
    id: u64,
    phase: Phase,
    opening: Option<Opening>,
    db: Option<TaskDb>,
    producer: u64,
    position: u64,
    epoch: u64,
    state: State,
    dirty: Vec<u64>,
    unapplied: Vec<u64>,
    output: Vec<u64>,
    /// Those that are not in a file of the database yet, as far as it knows.
    places: Vec<(u64, Place)>,
}

impl Owner {
    fn new(id: u64) -> Self {
        Owner {
            id,
            phase: Phase::New,
            opening: None,
            db: None,
            producer: 0,
            position: 0,
            epoch: 0,
            state: State::new(),
            dirty: Vec::new(),
            unapplied: Vec::new(),
            output: Vec::new(),
            places: Vec::new(),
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

/// What an owner does wrong.
#[derive(Clone, Copy, PartialEq)]
enum Fault {
    None,
    /// It takes the producer before it opens the database.
    ProducerFirst,
    /// It forgets places as soon as the changes are applied, without waiting for a file.
    ForgetPlaces,
    /// It deletes objects that a commit names.
    DeleteNamed,
    /// Somebody who reads from outside is told what is not committed yet.
    ReadStaged,
}

struct World {
    kafka: Kafka,
    store: Arc<dyn ObjectStore>,
    fault: Fault,
    /// What a reader has been told some time ago.
    before: Committed,
    /// What the last owner wanted to commit.
    staged: Committed,
    /// What happened so far, to explain a failure.
    trace: Vec<String>,
}

impl World {
    fn log(&mut self, what: String) {
        self.trace.push(what);
    }

    /// One step of an owner. An error means that the owner gives up, as a task does.
    async fn step(&mut self, owner: &mut Owner, random: &mut fastrand::Rng) -> Result<(), String> {
        let error = |e: anyhow::Error| format!("{e:#}");
        let id = owner.id;
        owner.phase = match &owner.phase {
            Phase::New if self.fault != Fault::ProducerFirst => {
                owner.opening = Some(Opening::start(&self.store).await);
                self.log(format!("{id}: open"));
                Phase::Opened
            }
            Phase::Opened | Phase::New => {
                self.kafka.producer += 1;
                owner.producer = self.kafka.producer;
                self.log(format!("{id}: init producer {}", owner.producer));
                Phase::HasProducer
            }
            Phase::HasProducer => Phase::HasOffset(self.kafka.offset, self.kafka.committed.clone()),
            Phase::HasOffset(offset, committed) => {
                let opening = match owner.opening.take() {
                    Some(opening) => opening,
                    None => Opening::start(&self.store).await,
                };
                let result = opening.finish(committed.clone()).await;
                let recovered = result.as_ref().map(|(_, r)| r);
                self.log(format!("{id}: recover {committed:?}: {recovered:?}"));
                let (db, _) = result.map_err(error)?;
                for k in 0..KEYS {
                    let value = db.get(&store_key(FIRST_STORE, &k.to_be_bytes())).await;
                    if let Some(v) = value.map_err(error)? {
                        owner.state.insert(k, crate::Value::read(&v).unwrap());
                    }
                }
                owner.db = Some(db);
                (owner.position, owner.epoch) = (*offset, committed.epoch);
                // Also one that is locked out by now: it still calls services and sends early results (C-13).
                let want = expected(*offset);
                if owner.state != want {
                    let got = &owner.state;
                    return Err(format!("WRONG STATE at {offset}: {got:?}, not {want:?}"));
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
                let place = db.stage(owner.epoch, &changes, &[]).await.map_err(error)?;
                let (epoch, at) = (owner.epoch, owner.position);
                self.log(format!("{id}: stage {epoch} at {at}: {place}"));
                owner.places.push((epoch, place));
                let places = owner.places.iter().map(|(_, p)| p.clone()).collect();
                self.staged = Committed { epoch, places };
                Phase::Staged
            }
            Phase::Staged => {
                if owner.producer != self.kafka.producer {
                    return Err("the producer is fenced".into());
                }
                let epoch = owner.epoch;
                self.log(format!("{id}: commit {epoch}"));
                let places = owner.places.iter().map(|(_, p)| p.clone()).collect();
                self.kafka.offset = owner.position;
                self.kafka.committed = Committed { epoch, places };
                self.kafka.output.append(&mut owner.output);
                self.kafka.bounds.push(owner.position);
                let db = owner.db.as_ref().unwrap();
                if random.bool() {
                    let mut keys = std::mem::take(&mut owner.unapplied);
                    keys.sort();
                    keys.dedup();
                    let all = owner.changes(&keys).freeze();
                    let applied = db.apply(epoch, &all).await;
                    let ok = applied.is_ok();
                    self.log(format!("{id}: apply {epoch} {keys:?}: {ok}"));
                    applied.map_err(error)?;
                    if self.fault == Fault::ForgetPlaces {
                        owner.places.clear();
                    }
                }
                if random.u8(..3) == 0 {
                    let flushed = db.flush().await;
                    self.log(format!("{id}: flush: {:?}", flushed.as_ref().ok()));
                    let flushed = flushed.map_err(error)?;
                    owner.places.retain(|(e, _)| *e > flushed);
                }
                Phase::Running
            }
        };
        Ok(())
    }

    /// Deletes all objects that no commit names, except those that somebody may still be about to name. In reality, that
    /// is what the age of an object says.
    async fn clean(&mut self, owners: &[Owner]) {
        let about_to = |o: &&Owner| o.producer == self.kafka.producer;
        let about_to = owners.iter().filter(about_to).flat_map(|o| &o.places);
        let about_to = about_to.map(|(_, p)| p);
        let named = self
            .kafka
            .committed
            .places
            .iter()
            .chain(&self.before.places);
        let mut named: BTreeSet<_> = named.chain(about_to).map(|p| p.object.clone()).collect();
        if self.fault == Fault::DeleteNamed {
            named.clear();
        }
        let wal = Wal::alone(self.store.clone());
        let n = wal.clean(Duration::ZERO, async || Ok(named)).await;
        self.log(format!("clean: {n:?}"));
    }

    /// Everybody is gone, and a new owner starts: does it find the state that belongs to the offset?
    async fn check_takeover(&mut self) -> Result<(), String> {
        let error = |e: anyhow::Error| format!("LOST STATE: {e:#}");
        let opening = Opening::start(&self.store).await;
        let opened = opening.finish(self.kafka.committed.clone()).await;
        let (db, _) = opened.map_err(error)?;
        let mut state = State::new();
        for k in 0..KEYS {
            let value = db.get(&store_key(FIRST_STORE, &k.to_be_bytes())).await;
            if let Some(v) = value.map_err(error)? {
                state.insert(k, crate::Value::read(&v).unwrap());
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
        let wal = || Wal::outside(self.store.clone(), "wal");
        let open = |c| Reader::open_at("db", self.store.clone(), wal(), c);
        let error = |e: anyhow::Error| format!("READER: {e:#}");
        let Some(reader) = open(None).await.map_err(error)? else {
            return Ok(()); // no database yet
        };
        let epoch = reader.epoch();
        let Committed {
            epoch: committed,
            places,
        } = &kafka.committed;
        // Whatever is not in there has to be in the log.
        if epoch > *committed || epoch + (places.len() as u64) < *committed {
            return Err(format!(
                "READER at checkpoint {epoch}, committed is {committed}, with {places:?}"
            ));
        }
        self.check_reader(&reader).await?;
        // With what Kafka says, now or some time ago.
        let last = match self.fault {
            Fault::ReadStaged => &self.staged,
            _ => &kafka.committed,
        };
        for says in [last, &self.before] {
            let reader = open(Some(says.clone())).await.map_err(error)?;
            let reader = reader.ok_or("READER: the database is gone")?;
            let got = reader.epoch();
            if got > *committed || got < says.epoch {
                return Err(format!(
                    "READER at checkpoint {got}, committed is {committed}, and it was told {says:?}"
                ));
            }
            self.check_reader(&reader).await?;
        }
        Ok(())
    }

    /// Whether it has the state of its checkpoint.
    async fn check_reader(&self, reader: &Reader) -> Result<(), String> {
        let offset = match reader.epoch() {
            0 => 0,
            epoch => self.kafka.bounds[epoch as usize - 1],
        };
        let mut got = State::new();
        let mut scan = reader
            .scan(FIRST_STORE, b"")
            .await
            .map_err(|e| e.to_string())?;
        while let Some((k, v)) = scan.next().await.map_err(|e| e.to_string())? {
            let key = u64::from_be_bytes(k[..].try_into().unwrap());
            got.insert(key, crate::Value::read(&v).unwrap());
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
async fn simulate(seed: u64, fault: Fault) -> (Result<(), String>, u64) {
    let mut random = fastrand::Rng::with_seed(seed);
    let mut world = World {
        kafka: Kafka::default(),
        store: Arc::new(InMemory::new()),
        fault,
        before: Committed::default(),
        staged: Committed::default(),
        trace: Vec::new(),
    };
    let result = all_steps(&mut world, &mut random).await;
    let trace = world.trace.join("\n  ");
    let result = result.map_err(|e| format!("{e}\n  {trace}"));
    (result, world.kafka.committed.epoch)
}

async fn all_steps(world: &mut World, random: &mut fastrand::Rng) -> Result<(), String> {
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
            match world.step(&mut owners[i], random).await {
                Ok(()) => {}
                Err(e) if e.starts_with("WRONG") => return Err(e),
                Err(_) => {
                    owners.swap_remove(i);
                    break;
                }
            }
        }
        // A crash: nothing gets flushed or closed.
        if !owners.is_empty() && random.u8(..12) == 0 {
            let owner = owners.swap_remove(random.usize(..owners.len()));
            world.log(format!("{}: crash", owner.id));
        }
        if random.u8(..6) == 0 {
            world.clean(&owners).await;
        }
        if random.u8(..4) == 0 {
            world.check().await?;
        }
        if random.u8(..8) == 0 {
            world.before = world.kafka.committed.clone();
        }
    }
    world.check().await?;
    world.check_takeover().await
}

fn runs() -> u64 {
    std::env::var("RUNS").map_or(200, |r| r.parse().unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn exactly_once_in_every_interleaving() {
    let mut checkpoints = 0;
    for seed in 0..runs() {
        let (result, epoch) = simulate(seed, Fault::None).await;
        if let Err(e) = result {
            panic!("seed {seed}: {e}");
        }
        checkpoints += epoch;
    }
    println!("{checkpoints} checkpoints");
    assert!(checkpoints > runs());
}

/// Before there was a common log, this order lost state: an owner that hung in between woke up with old offsets, locked out
/// its successor, and dropped what that had committed. Now nothing is in the database that is not committed.
#[tokio::test(flavor = "multi_thread")]
async fn taking_the_producer_first_does_no_harm_any_more() {
    for seed in 0..runs() {
        if let (Err(e), _) = simulate(seed, Fault::ProducerFirst).await {
            panic!("seed {seed}: {e}");
        }
    }
}

/// The simulation is able to find the problems that the places are about, and readers that are told too much.
#[tokio::test(flavor = "multi_thread")]
async fn forgetting_deleting_or_reading_too_early_is_found() {
    for fault in [Fault::ForgetPlaces, Fault::DeleteNamed, Fault::ReadStaged] {
        let mut found = 0;
        for seed in 0..runs() / 4 {
            if let (Err(e), _) = simulate(seed, fault).await {
                if found == 0 {
                    println!("seed {seed}: {}", e.lines().next().unwrap_or_default());
                }
                found += 1;
            }
        }
        assert!(found > 0);
    }
}
