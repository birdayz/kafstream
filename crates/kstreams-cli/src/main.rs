//! `kstreams`: looks into applications and their state. It only reads, and can be used while the
//! application is running.

use std::sync::Arc;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand, ValueEnum};
use comfy_table::presets::UTF8_BORDERS_ONLY;
use comfy_table::{CellAlignment, ContentArrangement, Table};
use futures::{StreamExt, TryStreamExt};
use kafka_client::client::LATEST;
use kafka_client::{Client, Security};
use kstreams::layout::{AppInfo, Layout, SubInfo, open_store};
use kstreams::runtime::{
    COUNTERS, NOTES, StoreInfo, list_of, partition_for, sessions_of, show_bounds,
};
use kstreams::state::{Commits, Reader};
use kstreams::{KeySchema, ValueSchema};
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor, SerializeOptions};
use serde_json::{Map, Value};
use slatedb::object_store::ObjectStore;

#[derive(Parser)]
#[command(
    name = "kstreams",
    version,
    about = "Looks into kstreams applications and their state"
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
        Some(b) => Some(Client::connect_with(b, "kstreams-cli", Security::from_env()?).await?),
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
            let (bytes, of) = (s.info.key.find(&key))
                .with_context(|| format!("{key:?} is not a key of {name}: {:?}", s.info.key))?;
            let partition = partition_for(&of, s.sub.partitions as usize) as i32;
            let db = s.reader(partition).await?;
            let db = db.with_context(|| format!("no state for partition {partition} yet"))?;
            let (id, _) =
                (db.store(&name)).context("the task has not started with this store yet")?;
            let value = db.get(id, &bytes).await?;
            let value =
                value.with_context(|| format!("no key {key:?} in partition {partition}"))?;
            println!("{}", serde_json::to_string_pretty(&s.decode(&value)?)?);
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
            let mut rows = s.scan(&prefix, partition, limit, top.as_deref()).await?;
            if let Some(field) = &top {
                rows.sort_by(|a, b| number(&b.2, field).total_cmp(&number(&a.2, field)));
            }
            if limit > 0 {
                rows.truncate(limit);
            }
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
    let commits = commits(&kafka, app).await?;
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
        let lags = match kafka.iter().zip(&commits).next() {
            Some((client, commits)) => Some(lags(client, commits, sub).await?),
            None => None,
        };
        let mut table = new_table(&["PARTITION", "CHECKPOINT", "LAG"]);
        let readers: Vec<Option<Reader>> = futures::stream::iter(0..sub.partitions)
            .map(|p| Reader::open(app, sub, p, store.clone(), commits.as_ref()))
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
async fn lags(client: &Client, commits: &Commits, sub: &SubInfo) -> Result<Vec<i64>> {
    let mut lags = vec![0; sub.partitions as usize];
    for topic in &sub.sources {
        for p in 0..sub.partitions {
            let end = client.list_offset(topic, p, LATEST, true).await?;
            lags[p as usize] += end - commits.offset(topic, p);
        }
    }
    Ok(lags)
}

/// Has to be asked before the state is opened.
async fn commits(kafka: &Option<Client>, app: &str) -> Result<Option<Commits>> {
    Ok(match kafka {
        Some(client) => Some(Commits::load(client, app).await?),
        None => None,
    })
}

async fn load(store: &dyn ObjectStore, app: &str) -> Result<(AppInfo, Vec<u8>)> {
    let loaded = Layout::new(app).load(store).await;
    loaded.with_context(|| format!("no application {app:?} here, see `kstreams apps`"))
}

struct Store {
    objects: Arc<dyn ObjectStore>,
    app: String,
    commits: Option<Commits>,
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
        | ValueSchema::Member(_, of) = schema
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
            objects,
            app: app.to_string(),
            commits: commits(&kafka, app).await?,
            sub: sub.clone(),
            info,
            message,
        })
    }

    async fn reader(&self, partition: i32) -> Result<Option<Reader>> {
        let (objects, commits) = (self.objects.clone(), self.commits.as_ref());
        Reader::open(&self.app, &self.sub, partition, objects, commits).await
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
                let (group, value) = kstreams::runtime::member_of(value)?;
                let group = key_text(key, group).into();
                let mut fields = Map::from_iter([("group".to_string(), group)]);
                fields.extend(self.fields(of, value)?);
                return Ok(fields.into());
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
            && let Some(message) = &self.message
            && message.get_field_by_name(field).is_none()
        {
            let names: Vec<_> = message.fields().map(|f| f.name().to_string()).collect();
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

fn key_text(schema: &KeySchema, key: &[u8]) -> String {
    schema.show(key).unwrap_or_else(|_| hex(key))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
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
            let fields: Vec<String> = match &store.message {
                Some(message) => message.fields().map(|f| f.name().to_string()).collect(),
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
