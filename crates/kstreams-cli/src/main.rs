//! `kstreams`: looks into applications and their state. It only reads, and can be used while the
//! application is running.

use std::sync::Arc;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand, ValueEnum};
use comfy_table::presets::UTF8_BORDERS_ONLY;
use comfy_table::{CellAlignment, ContentArrangement, Table};
use futures::{StreamExt, TryStreamExt};
use kafka_client::Client;
use kafka_client::client::LATEST;
use kstreams::layout::{AppInfo, Layout, SubInfo, open_store};
use kstreams::runtime::{StoreInfo, partition_for};
use kstreams::state::Reader;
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
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// List applications
    Apps,
    /// Show the topology, tasks and stores of an application
    Show {
        app: String,
        /// Also show how far each task is behind
        #[arg(long, env = "KAFKA_BROKERS")]
        brokers: Option<String>,
    },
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
    match cli.command {
        Command::Apps => apps(&*store).await,
        Command::Show { app, brokers } => show(store, &app, brokers).await,
        Command::Get {
            app,
            store: name,
            key,
        } => {
            let s = Store::open(store, &app, &name).await?;
            let bytes = (s.info.key.parse(&key))
                .with_context(|| format!("{key:?} is not a key of {name}: {:?}", s.info.key))?;
            let partition = partition_for(&bytes, s.sub.partitions as usize) as i32;
            let db = s.reader(partition).await?;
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
            let s = Store::open(store, &app, &name).await?;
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

async fn show(store: Arc<dyn ObjectStore>, app: &str, brokers: Option<String>) -> Result<()> {
    let (info, _) = load(&*store, app).await?;
    for sub in &info.subs {
        println!(
            "{}: {} -> {}",
            sub.name,
            sub.sources.join(", "),
            sub.sinks.join(", ")
        );
        for s in &sub.stores {
            println!("  store {}: {}", s.name, s.value);
        }
        let lags = match &brokers {
            Some(b) => Some(lags(b, app, sub).await?),
            None => None,
        };
        let mut table = new_table(&["PARTITION", "CHECKPOINT", "LAG"]);
        let epochs: Vec<Option<u64>> = futures::stream::iter(0..sub.partitions)
            .map(|p| {
                let (store, path) = (store.clone(), Layout::new(app).task_db(&sub.name, p));
                async move { Some(Reader::open(&path, store).await.ok()?.epoch()) }
            })
            .buffered(16)
            .collect()
            .await;
        for (p, epoch) in epochs.into_iter().enumerate() {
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

/// Records per partition that are not covered by a checkpoint yet.
async fn lags(brokers: &str, app: &str, sub: &SubInfo) -> Result<Vec<i64>> {
    let client = Client::connect(brokers, "kstreams-cli").await?;
    let mut lags = vec![0; sub.partitions as usize];
    for topic in &sub.sources {
        let parts: Vec<_> = (0..sub.partitions).map(|p| (topic.as_str(), p)).collect();
        let committed = client.committed_offsets(app, &parts).await?;
        for p in 0..sub.partitions {
            let end = client.list_offset(topic, p, LATEST, true).await?;
            let at = committed.get(&(topic.clone(), p)).map_or(0, |c| c.offset);
            lags[p as usize] += end - at;
        }
    }
    Ok(lags)
}

async fn load(store: &dyn ObjectStore, app: &str) -> Result<(AppInfo, Vec<u8>)> {
    let loaded = Layout::new(app).load(store).await;
    loaded.with_context(|| format!("no application {app:?} here, see `kstreams apps`"))
}

struct Store {
    objects: Arc<dyn ObjectStore>,
    layout: Layout,
    sub: SubInfo,
    info: StoreInfo,
    /// If the values are protobuf messages.
    message: Option<MessageDescriptor>,
}

type Row = (i32, String, Map<String, Value>);

impl Store {
    async fn open(objects: Arc<dyn ObjectStore>, app: &str, name: &str) -> Result<Self> {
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
        let message = match &info.value {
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
            layout: Layout::new(app),
            sub: sub.clone(),
            info,
            message,
        })
    }

    async fn reader(&self, partition: i32) -> Result<Reader> {
        let path = self.layout.task_db(&self.sub.name, partition);
        let reader = Reader::open(&path, self.objects.clone()).await;
        reader.with_context(|| format!("no state for partition {partition} yet"))
    }

    fn decode(&self, value: &[u8]) -> Result<Map<String, Value>> {
        let one = |v: Value| Map::from_iter([("value".to_string(), v)]);
        let Some(message) = &self.message else {
            return Ok(match plain(&self.info.value, value)? {
                Value::Object(fields) => fields,
                other => one(other),
            });
        };
        let message = DynamicMessage::decode(message.clone(), value)?;
        let options = SerializeOptions::new()
            .skip_default_fields(false)
            .stringify_64_bit_integers(false)
            .use_proto_field_name(true);
        match message.serialize_with_options(serde_json::value::Serializer, &options)? {
            Value::Object(fields) => Ok(fields),
            other => Ok(one(other)),
        }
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
        let Ok(db) = self.reader(partition).await else {
            return Ok(Vec::new());
        };
        let Some((id, _)) = db.store(&self.info.name) else {
            return Ok(Vec::new());
        };
        let mut scan = db.scan(id, prefix.as_bytes()).await?;
        let mut rows: Vec<Row> = Vec::new();
        while let Some((key, value)) = scan.next().await? {
            rows.push((
                partition,
                key_text(&self.info.key, &key),
                self.decode(&value)?,
            ));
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
