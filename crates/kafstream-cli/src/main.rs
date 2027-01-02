//! `kafstream`: looks into applications and their state. It only reads, and can be used while the
//! application is running.

use std::sync::Arc;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand, ValueEnum};
use comfy_table::presets::UTF8_BORDERS_ONLY;
use comfy_table::{CellAlignment, ContentArrangement, Table};
use futures::{StreamExt, TryStreamExt};
use kafka_client::client::LATEST;
use kafka_client::{Client, Security};
use kafstream::layout::{AppInfo, Layout, SubInfo, open_store};
use kafstream::runtime::{
    COUNTERS, NOTES, StoreInfo, list_of, partition_for, sessions_of, show_bounds,
};
use kafstream::state::{AppReader, Reader};
use kafstream::{KeySchema, ValueSchema};
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor, SerializeOptions};
use serde_json::{Map, Value};
use slatedb::object_store::ObjectStore;

#[derive(Parser)]
#[command(
    name = "kafstream",
    version,
    about = "Looks into kafstream applications and their state"
)]
struct Cli {
    /// Where the state is, for example s3://bucket/prefix
    #[arg(
        long,
        env = "KSTREAMS_STATE",
        global = true,
        default_value = "s3://state"
    )]
    state: String,
    /// With Kafka, `get` and `scan` have everything that is committed, and `show` says how far each task is behind.
    /// Without, the state can be a minute old. For TLS and a login, set KAFKA_SECURITY_PROTOCOL, KAFKA_SASL_MECHANISM,
    /// KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD and KAFKA_SSL_CA_LOCATION
    #[arg(long, env = "KAFKA_BROKERS", global = true)]
    brokers: Option<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// List applications
    Apps,
    /// Show the topology, tasks and stores of an application
    Show { app: String },
    /// Look up one key
    Get {
        app: String,
        store: String,
        key: String,
    },
    /// List the entries of a store
    Scan {
        app: String,
        store: String,
        /// Only keys that start with this
        #[arg(long, default_value = "")]
        prefix: String,
        #[arg(long)]
        partition: Option<i32>,
        /// Entries to show, 0 for all
        #[arg(short = 'n', long, default_value_t = 20)]
        limit: usize,
        /// Show the entries with the highest value of this field. Reads the whole store
        #[arg(long)]
        top: Option<String>,
        #[arg(short, long, value_enum, default_value = "table")]
        output: Format,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum Format {
    Table,
    /// One object per line
    Json,
}

#[tokio::main]
async fn main() -> Result<()> {
    // End quietly when the output goes to a command like `head`. Rust turns that into a panic by default.
    // SAFETY: no other thread changes signal handlers.
    unsafe { libc::signal(libc::SIGPIPE, libc::SIG_DFL) };
    let cli = Cli::parse();
    let store = open_store(&cli.state)?;
    let kafka = match &cli.brokers {
        Some(b) => Some(Client::connect_with(b, "kafstream-cli", Security::from_env()?).await?),
        None => None,
    };
    if kafka.is_none() && matches!(cli.command, Command::Get { .. } | Command::Scan { .. }) {
        eprintln!("This state can be a minute old. With --brokers, it is the newest one.");
    }
    match cli.command {
        Command::Apps => apps(&*store).await,
        Command::Show { app } => show(store, &app, kafka).await,
        Command::Get {
            app,
            store: name,
            key,
        } => {
            let s = Store::open(store, &app, &name, kafka).await?;
            println!("{}", serde_json::to_string_pretty(&s.get(&key).await?)?);
            Ok(())
        }
        Command::Scan {
            app,
            store: name,
            prefix,
            partition,
            limit,
            top,
            output,
        } => {
            let s = Store::open(store, &app, &name, kafka).await?;
            let rows = s.scan(&prefix, partition, limit, top.as_deref()).await?;
            print_rows(&s, rows, output)
        }
    }
}

async fn apps(store: &dyn ObjectStore) -> Result<()> {
    let mut table = new_table(&["APP", "SUB-TOPOLOGIES", "TASKS", "STORES"]);
    for dir in store.list_with_delimiter(None).await?.common_prefixes {
        let Ok((info, _)) = Layout::new(dir.as_ref()).load(store).await else {
            continue;
        };
        let stores: Vec<_> = info
            .subs
            .iter()
            .flat_map(|s| s.stores.iter().map(|s| s.name.clone()))
            .collect();
        table.add_row([
            info.app_id,
            info.subs.len().to_string(),
            info.subs
                .iter()
                .map(|s| s.partitions)
                .sum::<i32>()
                .to_string(),
            stores.join(", "),
        ]);
    }
    println!("{table}");
    Ok(())
}

async fn show(store: Arc<dyn ObjectStore>, app: &str, kafka: Option<Client>) -> Result<()> {
    let (info, _) = load(&*store, app).await?;
    let states = states(store, app, &kafka);
    for sub in &info.subs {
        println!(
            "{}: {} -> {}",
            sub.name,
            sub.sources.join(", "),
            sub.sinks.join(", ")
        );
        // Next to a store with windows is one that says which of them are closed, and more. Joins have one too.
        let notes = |s: &StoreInfo| {
            let of = s.name.strip_suffix(NOTES).map(str::to_string);
            of.filter(|_| s.key == KeySchema::Struct(vec![KeySchema::Bytes]))
        };
        for s in sub.stores.iter().filter(|s| notes(s).is_none()) {
            println!("  store {}: {}", s.name, s.value);
        }
        let mut table = new_table(&["PARTITION", "CHECKPOINT", "LAG"]);
        let readers: Vec<Option<Reader>> = futures::stream::iter(0..sub.partitions)
            .map(|p| states.task(sub, p))
            .buffered(16)
            .try_collect()
            .await?;
        for (of, name) in (sub.stores.iter()).filter_map(|s| Some((notes(s)?, &s.name))) {
            let [late, corrections] = counters(&readers, name).await?;
            if late + corrections > 0 {
                println!(
                    "  {of}: {late} records came too late and were dropped, {corrections} after the result was sent"
                );
            }
        }
        let lags = match &kafka {
            Some(client) => Some(lags(client, &readers, sub).await?),
            None => None,
        };
        let epochs = readers.iter().map(|r| r.as_ref().map(Reader::epoch));
        for (p, epoch) in epochs.enumerate() {
            let or_dash = |x: Option<String>| x.unwrap_or("-".into());
            table.add_row([
                p.to_string(),
                or_dash(epoch.map(|e| e.to_string())),
                or_dash(lags.as_ref().map(|l| l[p].to_string())),
            ]);
        }
        for c in 0..3 {
            table
                .column_mut(c)
                .expect("has 3 columns")
                .set_cell_alignment(CellAlignment::Right);
        }
        println!("{table}");
    }
    Ok(())
}

/// Of a store with windows, for all partitions together.
async fn counters(tasks: &[Option<Reader>], notes: &str) -> Result<[u64; 2]> {
    let mut sums = [0; 2];
    for task in tasks.iter().flatten() {
        let Some((id, _)) = task.store(notes) else {
            continue;
        };
        for (sum, counter) in sums.iter_mut().zip(COUNTERS) {
            let n = task.get(id, counter).await?;
            *sum += n.map_or(Ok(0), |n| n[..].try_into().map(u64::from_be_bytes))?;
        }
    }
    Ok(sums)
}

/// Records per partition that are not covered by a checkpoint yet.
async fn lags(client: &Client, tasks: &[Option<Reader>], sub: &SubInfo) -> Result<Vec<i64>> {
    let mut lags = vec![0; sub.partitions as usize];
    for topic in &sub.sources {
        for p in 0..sub.partitions {
            let end = client.list_offset(topic, p, LATEST, true).await?;
            let task = tasks[p as usize].as_ref();
            lags[p as usize] += end - task.and_then(|t| t.offset(topic)).unwrap_or(0);
        }
    }
    Ok(lags)
}

/// With Kafka, everything that is committed.
fn states(objects: Arc<dyn ObjectStore>, app: &str, kafka: &Option<Client>) -> AppReader {
    let states = AppReader::new(objects, app);
    match kafka {
        Some(client) => states.with_wal(client.clone()),
        None => states,
    }
}

async fn load(store: &dyn ObjectStore, app: &str) -> Result<(AppInfo, Vec<u8>)> {
    let loaded = Layout::new(app).load(store).await;
    loaded.with_context(|| format!("no application {app:?} here, see `kafstream apps`"))
}

struct Store {
    states: AppReader,
    sub: SubInfo,
    info: StoreInfo,
    /// If the values are protobuf messages, or have some in them.
    message: Option<MessageDescriptor>,
}

type Row = (i32, String, Map<String, Value>);

impl Store {
    async fn open(
        objects: Arc<dyn ObjectStore>,
        app: &str,
        name: &str,
        kafka: Option<Client>,
    ) -> Result<Self> {
        let (info, descriptors) = load(&*objects, app).await?;
        let find = |s: &SubInfo| s.stores.iter().position(|s| s.name == name);
        let Some((sub, index)) = info.subs.iter().find_map(|s| Some((s, find(s)?))) else {
            let names: Vec<_> = info
                .subs
                .iter()
                .flat_map(|s| s.stores.iter().map(|s| s.name.as_str()))
                .collect();
            bail!("no store {name:?} in {app}, there is: {}", names.join(", "));
        };
        let info = sub.stores[index].clone();
        let mut schema = &info.value;
        while let ValueSchema::List(of)
        | ValueSchema::Sessions(of)
        | ValueSchema::Group(of)
        | ValueSchema::Member(_, of)
        | ValueSchema::Pending(of)
        | ValueSchema::Matched(of) = schema
        {
            schema = of;
        }
        let message = match schema {
            ValueSchema::Proto(name) => {
                let message = DescriptorPool::decode(&*descriptors)?.get_message_by_name(name);
                Some(message.with_context(|| {
                    format!("the application did not register {name}, see `Topology::descriptors`")
                })?)
            }
            _ => None,
        };
        Ok(Store {
            states: states(objects, app, &kafka),
            sub: sub.clone(),
            info,
            message,
        })
    }

    async fn reader(&self, partition: i32) -> Result<Option<Reader>> {
        self.states.task(&self.sub, partition).await
    }

    fn is_queue_map(&self) -> bool {
        if matches!(
            self.info.value,
            ValueSchema::Pending(_) | ValueSchema::Matched(_)
        ) {
            return true;
        }
        let Some((queue, "positions" | "ready")) = self.info.name.rsplit_once('.') else {
            return false;
        };
        self.sub.stores.iter().any(|store| {
            matches!(store.value, ValueSchema::Pending(_))
                && store.name.strip_suffix(".entries") == Some(queue)
        })
    }

    async fn get(&self, key: &str) -> Result<Map<String, Value>> {
        let name = &self.info.name;
        let invalid = || format!("{key:?} is not a key of {name}: {:?}", self.info.key);
        // Queue maps store key parts, not the original Kafka partition bytes.
        if self.is_queue_map() {
            let bytes = queue_key(&self.info.key, key).with_context(invalid)?;
            for partition in 0..self.sub.partitions {
                let Some(db) = self.reader(partition).await? else {
                    continue;
                };
                let result = match db.store(name) {
                    Some((id, _)) => db.get(id, &bytes).await,
                    None => Ok(None),
                };
                let closed = db.close().await;
                let value = result?;
                closed?;
                if let Some(value) = value {
                    return self.decode(&value);
                }
            }
            bail!("no key {key:?} in {name}");
        }
        let (bytes, of) = self.info.key.find(key).with_context(invalid)?;
        let partition = partition_for(&of, self.sub.partitions as usize) as i32;
        let db = self.reader(partition).await?;
        let db = db.with_context(|| format!("no state for partition {partition} yet"))?;
        let (id, _) = db
            .store(name)
            .context("the task has not started with this store yet")?;
        let value = db.get(id, &bytes).await?;
        let value = value.with_context(|| format!("no key {key:?} in partition {partition}"))?;
        self.decode(&value)
    }

    fn columns(&self) -> Option<Vec<String>> {
        // In a queue the protobuf descriptor describes only the nested `value`.
        let fields: &[&str] = match &self.info.value {
            ValueSchema::Pending(_) => &["match", "time", "headers", "value"],
            ValueSchema::Matched(_) => &["end", "value"],
            _ => {
                let message = self.message.as_ref()?;
                return Some(message.fields().map(|f| f.name().to_string()).collect());
            }
        };
        Some(fields.iter().map(|f| f.to_string()).collect())
    }

    fn decode(&self, value: &[u8]) -> Result<Map<String, Value>> {
        self.fields(&self.info.value, value)
    }

    fn fields(&self, schema: &ValueSchema, value: &[u8]) -> Result<Map<String, Value>> {
        Ok(match self.value(schema, value)? {
            Value::Object(fields) => fields,
            other => Map::from_iter([("value".to_string(), other)]),
        })
    }

    fn value(&self, schema: &ValueSchema, value: &[u8]) -> Result<Value> {
        let message = match schema {
            ValueSchema::List(of) => {
                let all = list_of(value)?.into_iter().map(|v| self.value(of, v));
                return all.collect();
            }
            ValueSchema::Sessions(of) => {
                let all = self.sessions(of, value)?.into_iter();
                return Ok(all.map(|(_, fields)| Value::Object(fields)).collect());
            }
            ValueSchema::Group(of) => {
                let (members, state) = value.split_first_chunk().context("a group is cut off")?;
                let members = u64::from_be_bytes(*members).into();
                let mut fields = Map::from_iter([("members".to_string(), members)]);
                fields.extend(self.fields(of, state)?);
                return Ok(fields.into());
            }
            ValueSchema::Member(key, of) => {
                let (group, value) = kafstream::runtime::member_of(value)?;
                let group = key_text(key, group).into();
                let mut fields = Map::from_iter([("group".to_string(), group)]);
                fields.extend(self.fields(of, value)?);
                return Ok(fields.into());
            }
            ValueSchema::Pending(of) => {
                let (id, time, headers, bytes) = kafstream::runtime::pending_of(value)?;
                let headers: Vec<_> = headers
                    .iter_nullable()
                    .map(|(name, v)| (name, v.map(hex)))
                    .collect();
                return Ok(
                    serde_json::json!({"match": id, "time": time, "headers": headers, "value": self.value(of, bytes)?}),
                );
            }
            ValueSchema::Matched(of) => {
                let (end, bytes) = kafstream::runtime::match_of(value)?;
                return Ok(serde_json::json!({"end": end, "value": self.value(of, bytes)?}));
            }
            ValueSchema::Proto(_) => self.message.as_ref().context("no message")?,
            _ => return plain(schema, value),
        };
        let message = DynamicMessage::decode(message.clone(), value)?;
        let options = SerializeOptions::new()
            .skip_default_fields(false)
            .stringify_64_bit_integers(false)
            .use_proto_field_name(true);
        Ok(message.serialize_with_options(serde_json::value::Serializer, &options)?)
    }

    /// Each with its bounds as text, which are also fields.
    fn sessions(
        &self,
        of: &ValueSchema,
        value: &[u8],
    ) -> Result<Vec<(String, Map<String, Value>)>> {
        let read = |(start, end, state): (i64, i64, &[u8])| {
            let window = show_bounds((start, end));
            let mut fields = Map::from_iter([("window".to_string(), window.clone().into())]);
            fields.extend(self.fields(of, state)?);
            Ok((window, fields))
        };
        sessions_of(value)?.into_iter().map(read).collect()
    }

    async fn scan(
        &self,
        prefix: &str,
        partition: Option<i32>,
        limit: usize,
        top: Option<&str>,
    ) -> Result<Vec<Row>> {
        if let Some(field) = top
            && let Some(names) = self.columns()
            && !names.iter().any(|name| name == field)
        {
            bail!("no field {field:?}, there is: {}", names.join(", "));
        }
        let partitions = match partition {
            Some(p) => p..p + 1,
            None => 0..self.sub.partitions,
        };
        // For the first rows it is not worth reading all partitions at once.
        let parallel = if limit == 0 || top.is_some() { 8 } else { 1 };
        let rows = futures::stream::iter(partitions)
            .map(|p| self.scan_partition(p, prefix, limit, top))
            .buffered(parallel);
        let mut rows = std::pin::pin!(rows);
        let mut out = Vec::new();
        while let Some(part) = rows.try_next().await? {
            out.extend(part);
            if top.is_none() && limit > 0 && out.len() >= limit {
                break;
            }
        }
        if let Some(field) = top {
            out.sort_by(|a, b| number(&b.2, field).total_cmp(&number(&a.2, field)));
        }
        if limit > 0 {
            out.truncate(limit);
        }
        Ok(out)
    }

    async fn scan_partition(
        &self,
        partition: i32,
        prefix: &str,
        limit: usize,
        top: Option<&str>,
    ) -> Result<Vec<Row>> {
        let Some(db) = self.reader(partition).await? else {
            return Ok(Vec::new());
        };
        let Some((id, _)) = db.store(&self.info.name) else {
            return Ok(Vec::new());
        };
        let mut scan = db.scan(id, prefix.as_bytes()).await?;
        let mut rows: Vec<Row> = Vec::new();
        while let Some((key, value)) = scan.next().await? {
            let text = key_text(&self.info.key, &key);
            match &self.info.value {
                ValueSchema::Sessions(of) => {
                    for (window, mut fields) in self.sessions(of, &value)? {
                        fields.remove("window");
                        rows.push((partition, format!("{text}@{window}"), fields));
                    }
                }
                _ => rows.push((partition, text, self.decode(&value)?)),
            }
            match top {
                None if limit > 0 && rows.len() >= limit => break,
                Some(field) if limit > 0 && rows.len() >= 2 * limit.max(1000) => {
                    rows.sort_by(|a, b| number(&b.2, field).total_cmp(&number(&a.2, field)));
                    rows.truncate(limit);
                }
                _ => {}
            }
        }
        Ok(rows)
    }
}

/// A value that is not a protobuf message.
fn plain(schema: &ValueSchema, value: &[u8]) -> Result<Value> {
    macro_rules! number {
        ($t:ty) => {
            <$t>::from_be_bytes(value.try_into()?).into()
        };
    }
    Ok(match schema {
        ValueSchema::Json(_) => serde_json::from_slice(value)?,
        // State has the names of the fields, and not the format of the topics.
        ValueSchema::Avro(_) => rmp_serde::from_slice(value)?,
        ValueSchema::Text => str::from_utf8(value)?.into(),
        ValueSchema::Number(name) => match name.as_str() {
            "u32" => number!(u32),
            "u64" => number!(u64),
            "i32" => number!(i32),
            "i64" => number!(i64),
            "f32" => number!(f32),
            "f64" => number!(f64),
            _ => (value != [0]).into(),
        },
        ValueSchema::Numbers(all) => {
            let mut rest = value;
            let mut fields = Map::new();
            for (name, t) in all {
                let len = if t.ends_with("32") { 4 } else { 8 };
                let (number, after) = rest.split_at_checked(len).context("too short")?;
                fields.insert(
                    name.clone(),
                    plain(&ValueSchema::Number(t.clone()), number)?,
                );
                rest = after;
            }
            fields.into()
        }
        _ => hex(value).into(),
    })
}

// Split off only the queue's ordinal. The original key may itself contain slashes.
fn queue_key(schema: &KeySchema, key: &str) -> Result<bytes::BytesMut> {
    use kafstream::Key;

    let KeySchema::Struct(parts) = schema else {
        return schema.parse(key);
    };
    let part = |of: &KeySchema, text: &str| {
        if *of == KeySchema::Text {
            let mut bytes = bytes::BytesMut::new();
            text.to_owned().write_part(&mut bytes);
            Ok(bytes)
        } else {
            KeySchema::Struct(vec![of.clone()]).parse(text)
        }
    };
    match parts.as_slice() {
        [KeySchema::Struct(pair)] => match pair.as_slice() {
            [of, KeySchema::U64] => {
                let (text, position) = key.rsplit_once('/').context("expected key/position")?;
                let mut bytes = part(of, text)?;
                position.parse::<u64>()?.write_part(&mut bytes);
                Ok(bytes)
            }
            [KeySchema::U64, of] => {
                let (turn, text) = key.split_once('/').context("expected turn/key")?;
                let mut bytes = bytes::BytesMut::new();
                turn.parse::<u64>()?.write_part(&mut bytes);
                bytes.extend_from_slice(&part(of, text)?);
                Ok(bytes)
            }
            _ => schema.parse(key),
        },
        [of] => part(of, key),
        _ => schema.parse(key),
    }
}

fn key_text(schema: &KeySchema, key: &[u8]) -> String {
    schema.show(key).unwrap_or_else(|_| hex(key))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn pending_records_and_matches_show_their_values() {
    use bytes::{BufMut, BytesMut};
    use slatedb::object_store::memory::InMemory;

    let reader = Store {
        states: AppReader::new(Arc::new(InMemory::new()), "app"),
        sub: SubInfo {
            name: "prices".into(),
            partitions: 1,
            sources: vec![],
            sinks: vec![],
            stores: vec![],
        },
        info: StoreInfo::new(
            "pending.entries",
            KeySchema::Bytes,
            ValueSchema::Pending(Box::new(ValueSchema::Text)),
        ),
        message: None,
    };
    let mut entry = BytesMut::new();
    entry.put_u64(7);
    entry.put_i64(42);
    entry.put_u32(3);
    for value in [Some(&[255u8][..]), None, Some(&[])] {
        entry.put_u32(2);
        entry.extend_from_slice(b"id");
        entry.put_u32(value.map_or(u32::MAX, |v| v.len() as u32));
        entry.extend_from_slice(value.unwrap_or_default());
    }
    entry.extend_from_slice(b"tea");
    assert_eq!(
        Value::Object(reader.decode(&entry).unwrap()),
        serde_json::json!({
            "match": 7, "time": 42, "headers": [["id", "ff"], ["id", null], ["id", ""]], "value": "tea"
        })
    );
    let schema = ValueSchema::Matched(Box::new(ValueSchema::Number("u64".into())));
    let data = [5u64.to_be_bytes(), 19u64.to_be_bytes()].concat();
    assert_eq!(
        reader.value(&schema, &data).unwrap(),
        serde_json::json!({"end":19, "value":5})
    );
}

#[cfg(test)]
async fn queued_protobufs(text: &str) -> Result<(Arc<dyn ObjectStore>, [Store; 4])> {
    use bytes::{BufMut, BytesMut};
    use prost_reflect::prost::Message;
    use prost_reflect::prost_types::EnumValueDescriptorProto;
    use slatedb::config::{FlushOptions, FlushType};
    use slatedb::object_store::{ObjectStoreExt, memory::InMemory};

    let objects = InMemory::new();
    let key = KeySchema::Struct(vec![<(String, u64) as kafstream::Key>::schema()]);
    let message = Box::new(ValueSchema::Proto(
        "google.protobuf.EnumValueDescriptorProto".into(),
    ));
    let entries = StoreInfo::new(
        "pending.entries",
        key.clone(),
        ValueSchema::Pending(message.clone()),
    );
    let matches = StoreInfo::new("pending.matches", key, ValueSchema::Matched(message));
    let positions = StoreInfo::new(
        "pending.positions",
        KeySchema::Struct(vec![KeySchema::Text]),
        ValueSchema::Numbers(
            ["first", "bound", "end", "last_missing"]
                .map(|name| (name.into(), "u64".into()))
                .into(),
        ),
    );
    let ready = StoreInfo::new(
        "pending.ready",
        KeySchema::Struct(vec![<(u64, String) as kafstream::Key>::schema()]),
        ValueSchema::Number("bool".into()),
    );
    let sub = SubInfo {
        name: "prices".into(),
        partitions: 3,
        sources: vec![],
        sinks: vec![],
        stores: vec![entries, matches, positions, ready],
    };
    let app = AppInfo {
        app_id: "app".into(),
        subs: vec![sub.clone()],
        topics: Default::default(),
        stores: Default::default(),
    };
    objects
        .put(&"app/app.json".into(), serde_json::to_vec(&app)?.into())
        .await?;
    objects
        .put(
            &"app/descriptors.pb".into(),
            DescriptorPool::global().encode_to_vec().into(),
        )
        .await?;

    fn db_key(id: u8, key: impl kafstream::Key) -> BytesMut {
        let mut bytes = BytesMut::new();
        bytes.put_u8(id);
        key.write_part(&mut bytes);
        bytes
    }
    let partition = partition_for(text.as_bytes(), 3);
    let path = Layout::new("app").task_db(&sub.name, partition as i32);
    let db = slatedb::Db::builder(path, Arc::new(objects.clone()))
        .with_seed(1)
        .build()
        .await?;
    let mut stores = serde_json::to_value(&sub.stores)?;
    for (i, store) in stores.as_array_mut().unwrap().iter_mut().enumerate() {
        store["id"] = (i + 1).into();
        store["since"] = 0.into();
    }
    let registry = serde_json::json!({"next": 5, "stores": stores});
    db.put(b"\0s", serde_json::to_vec(&registry)?).await?;
    for id in 0..2u64 {
        let payload = EnumValueDescriptorProto {
            number: Some(42 - id as i32),
            ..Default::default()
        }
        .encode_to_vec();
        let mut entry = BytesMut::new();
        entry.put_u64(id);
        entry.put_i64(100 + id as i64);
        entry.put_u32(0);
        entry.extend_from_slice(&payload);
        let mut matched = payload;
        matched.put_u64(id + 1);
        db.put(db_key(1, (text.to_owned(), id)), entry).await?;
        db.put(db_key(2, (text.to_owned(), id)), matched).await?;
    }
    let positions = [0u64, 2, 2, 0].map(u64::to_be_bytes).concat();
    db.put(db_key(3, text.to_owned()), positions).await?;
    db.put(db_key(4, (0u64, text.to_owned())), [1]).await?;
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;
    db.close().await?;
    let objects = Arc::new(objects);
    let stores = [
        Store::open(objects.clone(), "app", "pending.entries", None).await?,
        Store::open(objects.clone(), "app", "pending.matches", None).await?,
        Store::open(objects.clone(), "app", "pending.positions", None).await?,
        Store::open(objects.clone(), "app", "pending.ready", None).await?,
    ];
    Ok((objects, stores))
}

#[tokio::test]
async fn queue_get_closes_partition_readers() -> Result<()> {
    let (objects, [mut entries, ..]) = queued_protobufs("a").await?;
    entries.get("a/0").await?;
    assert!(entries.get("a/2").await.is_err());
    entries.info.name = "new.entries".into();
    assert!(entries.get("a/0").await.is_err());
    drop(entries);
    // A live manifest poller would still hold the object store.
    assert_eq!(Arc::strong_count(&objects), 1);
    Ok(())
}

#[test]
fn queue_keys_keep_the_whole_window() -> Result<()> {
    use kafstream::{Key, Timestamp, Windowed};

    fn check<K: Key>(key: K) -> Result<()> {
        let schema = KeySchema::Struct(vec![K::schema()]);
        let mut bytes = bytes::BytesMut::new();
        key.write_part(&mut bytes);
        let shown = key_text(&schema, &bytes);
        assert_eq!(queue_key(&schema, &shown)?, bytes);
        Ok(())
    }

    let time = Timestamp::from_millis;
    let window = Windowed::<(String, i32)>::new(("alice".into(), -5), time(-1000), time(60_000));
    check(window.clone())?;
    check((window.clone(), 42u64))?;
    check((42u64, window))
}

#[tokio::test]
async fn get_finds_queue_rows_by_their_scan_keys() -> Result<()> {
    for text in ["a", "orders/42"] {
        let (_, stores) = queued_protobufs(text).await?;
        let keys = [
            format!("{text}/0"),
            format!("{text}/0"),
            text.to_owned(),
            format!("0/{text}"),
        ];
        for (store, expected) in stores.into_iter().zip(keys) {
            let rows = store.scan("", None, 0, None).await?;
            let (partition, key, row) = &rows[0];
            assert_eq!(key, &expected);
            if text == "a" {
                // Hashing the stored key would read a different task in all four cases.
                assert_ne!(
                    *partition as usize,
                    partition_for(&store.info.key.parse(key)?, 3)
                );
            }
            assert_eq!(&store.get(key).await?, row);
        }
    }
    Ok(())
}

#[tokio::test]
async fn scan_shows_and_ranks_queue_fields() -> Result<()> {
    let (_, [entries, matches, ..]) = queued_protobufs("a").await?;
    for (store, top, columns) in [
        (entries, "time", vec!["match", "time", "headers", "value"]),
        (matches, "end", vec!["end", "value"]),
    ] {
        let rows = store.scan("", None, 1, Some(top)).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, "a/1");
        assert_eq!(rows[0].2["value"]["number"], 41);
        assert_eq!(store.columns().unwrap(), columns);
        assert!(store.scan("", None, 1, Some("number")).await.is_err());
    }
    Ok(())
}

fn number(row: &Map<String, Value>, field: &str) -> f64 {
    row.get(field)
        .and_then(Value::as_f64)
        .unwrap_or(f64::NEG_INFINITY)
}

fn new_table(header: &[&str]) -> Table {
    let mut table = Table::new();
    table
        .load_style(UTF8_BORDERS_ONLY)
        .set_content_arrangement(ContentArrangement::Dynamic);
    table.set_header(header);
    table
}

fn print_rows(store: &Store, rows: Vec<Row>, format: Format) -> Result<()> {
    match format {
        Format::Json => {
            for (partition, key, value) in rows {
                let row = serde_json::json!({ "partition": partition, "key": key, "value": value });
                println!("{row}");
            }
        }
        Format::Table => {
            let fields = match store.columns() {
                Some(fields) => fields,
                None => {
                    let mut names: Vec<String> = Vec::new();
                    for name in rows.iter().flat_map(|r| r.2.keys()) {
                        if !names.contains(name) {
                            names.push(name.clone());
                        }
                    }
                    names
                }
            };
            let mut header = vec!["PARTITION", "KEY"];
            header.extend(fields.iter().map(String::as_str));
            let mut table = new_table(&header);
            for (partition, key, value) in &rows {
                let cell = |f: &String| match value.get(f) {
                    Some(Value::String(s)) => s.clone(),
                    Some(v) => v.to_string(),
                    None => String::new(),
                };
                table.add_row(
                    [partition.to_string(), key.clone()]
                        .into_iter()
                        .chain(fields.iter().map(cell)),
                );
            }
            println!("{table}");
        }
    }
    Ok(())
}
