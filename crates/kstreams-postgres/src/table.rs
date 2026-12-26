//! A table in Postgres: its columns, how it is created and checked, and the statements that write to it.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::marker::PhantomData;
use std::sync::Arc;

use anyhow::{Context, bail, ensure};
use futures::FutureExt;
use futures::future::BoxFuture;
use kstreams::{Key, Result, Row, SinkRecord, Value};
use tokio_postgres::types::{Kind, ToSql, Type};

use crate::columns::{Array, Pg};
use crate::{Postgres, PostgresSink, Transaction, Write, create_progress, newest, relation};

const EVENT_TIME: &str = "event_time";
/// Where a row of a stream comes from, and the order.
const ORIGIN: [&str; 3] = ["writer", "checkpoint", "ordinal"];

/// How a value becomes a row.
pub trait Shape<V>: Send + Sync + 'static {
    #[doc(hidden)]
    fn columns(to: &mut Pg);
    #[doc(hidden)]
    fn write(&self, value: &V, to: &mut Pg) -> Result<()>;
}

/// The value is the row.
pub struct AsItIs;

impl<V: Row<Pg>> Shape<V> for AsItIs {
    fn columns(to: &mut Pg) {
        V::columns(to);
    }

    fn write(&self, value: &V, to: &mut Pg) -> Result<()> {
        value.write_columns(to)
    }
}

/// A function makes the row.
pub struct Mapped<F, R>(F, PhantomData<fn() -> R>);

impl<V, R: Row<Pg> + 'static, F: Fn(&V) -> R + Send + Sync + 'static> Shape<V> for Mapped<F, R> {
    fn columns(to: &mut Pg) {
        R::columns(to);
    }

    fn write(&self, value: &V, to: &mut Pg) -> Result<()> {
        (self.0)(value).write_columns(to)
    }
}

/// A destination that is not open yet. `await` it.
#[must_use = "await it to open it"]
pub struct Destination<K, V, S = AsItIs> {
    db: Postgres,
    name: String,
    upsert: bool,
    key: Option<String>,
    value: Option<String>,
    types: BTreeMap<String, String>,
    shape: S,
    of: PhantomData<fn() -> (K, V)>,
}

impl<K, V> Destination<K, V> {
    pub(crate) fn new(db: Postgres, name: &str, upsert: bool) -> Self {
        Self {
            db,
            name: name.into(),
            upsert,
            key: None,
            value: None,
            types: BTreeMap::new(),
            shape: AsItIs,
            of: PhantomData,
        }
    }

    /// Makes the row from the value, for a table that looks different, or a value that is not a
    /// [`Row`]. The columns of the key are not part of it.
    pub fn row<R, F>(self, make: F) -> Destination<K, V, Mapped<F, R>>
    where
        R: Row<Pg> + 'static,
        F: Fn(&V) -> R + Send + Sync + 'static,
    {
        Destination {
            db: self.db,
            name: self.name,
            upsert: self.upsert,
            key: self.key,
            value: self.value,
            types: self.types,
            shape: Mapped(make, PhantomData),
            of: PhantomData,
        }
    }
}

impl<K, V, S> Destination<K, V, S> {
    /// The column of a key such as a `String`, `key` by default. A struct has the names of its fields.
    pub fn key(mut self, column: &str) -> Self {
        self.key = Some(column.into());
        self
    }

    /// The column of a value such as a `String`, `value` by default. A struct has the names of its fields.
    pub fn value(mut self, column: &str) -> Self {
        self.value = Some(column.into());
        self
    }

    /// The type of a column if the table has to be created, such as the name of an enum, or `numeric(12, 2)`.
    /// Only needed if the usual type is not the right one, or if there is none.
    pub fn column_type(mut self, column: &str, sql: &str) -> Self {
        self.types.insert(column.into(), sql.into());
        self
    }
}

impl<K, V, S> IntoFuture for Destination<K, V, S>
where
    K: Key + Row<Pg>,
    V: Value,
    S: Shape<V>,
{
    type Output = Result<PostgresSink<K, V>>;
    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let name = self.name.clone();
        async move { self.open().await }
            .map(move |r| r.with_context(|| format!("Postgres destination {name:?}")))
            .boxed()
    }
}

impl<K, V, S> Destination<K, V, S>
where
    K: Key + Row<Pg>,
    V: Value,
    S: Shape<V>,
{
    async fn open(self) -> Result<PostgresSink<K, V>> {
        let relation = relation(&self.name)?;
        ensure!(
            K::COMPLETE,
            "all fields of the key have to be columns, otherwise two keys can share a row"
        );
        let (mut key, mut value) = (Pg::default(), Pg::default());
        K::columns(&mut key);
        S::columns(&mut value);
        let mut columns = names(&key, self.key.as_deref(), "key")?;
        let keys = columns.len();
        columns.extend(names(&value, self.value.as_deref(), "value")?);
        for (i, name) in columns.iter().enumerate() {
            ensure!(
                !name.is_empty() && name.len() <= 63 && !name.contains('\0'),
                "invalid column name {name:?}"
            );
            ensure!(
                !columns[..i].contains(name),
                "two columns are called {name:?}. If the value repeats the key, leave the field out with \
                 `#[row(skip)]`"
            );
            ensure!(
                self.upsert || !ORIGIN.contains(&&**name),
                "the sink uses the column {name:?} itself"
            );
        }
        if let Some(name) = self.types.keys().find(|name| !columns.contains(name)) {
            bail!("there is no column {name:?}");
        }

        let mut client = self.db.pool.get().await?;
        let tx = client.transaction().await?;
        create_progress(&tx).await?;
        let fields = || key.columns.iter().chain(&value.columns);
        let sql_type = |name: &String, accepts: fn(&Type) -> bool| {
            let known = USUAL.iter().find(|ty| accepts(ty));
            self.types
                .get(name)
                .cloned()
                .or_else(|| known.map(|ty| ty.to_string()))
        };
        let exists: bool = tx
            .query_one("SELECT to_regclass($1) IS NOT NULL", &[&relation])
            .await?
            .get(0);
        if !exists {
            let mut parts = Vec::new();
            if !self.upsert {
                parts.push(
                    "writer int NOT NULL, checkpoint bigint NOT NULL, ordinal bigint NOT NULL"
                        .to_string(),
                );
            }
            for (i, (name, field)) in columns.iter().zip(fields()).enumerate() {
                let ty = sql_type(name, field.accepts).with_context(|| {
                    format!(
                        "there is no usual column type for {name:?}, which is a {}. Name one with \
                         `column_type`, or use `#[row(json)]` or `#[row(as = \"..\")]`",
                        field.rust
                    )
                })?;
                let null = if i < keys { " NOT NULL" } else { "" };
                parts.push(format!("{} {ty}{null}", quote(name)));
            }
            if !columns.iter().any(|c| c == EVENT_TIME) {
                parts.push(format!("{EVENT_TIME} timestamptz NOT NULL"));
            }
            parts.push(match self.upsert {
                true => format!("PRIMARY KEY ({})", list(&columns[..keys])),
                false => format!("PRIMARY KEY ({})", ORIGIN.join(", ")),
            });
            tx.batch_execute(&format!("CREATE TABLE {relation} ({})", parts.join(", ")))
                .await
                .context("creating the table")?;
        }

        let found = Found::load(&tx, &relation).await?;
        let mut missing = String::new();
        for (name, field) in columns.iter().zip(fields()) {
            if !found.columns.contains_key(name) {
                let ty = sql_type(name, field.accepts).unwrap_or_else(|| "...".into());
                write!(
                    missing,
                    "\nALTER TABLE {relation} ADD COLUMN {} {ty};",
                    quote(name)
                )?;
            }
        }
        ensure!(
            missing.is_empty(),
            "the table exists, but not all columns:{missing}"
        );
        let event_time =
            !columns.iter().any(|c| c == EVENT_TIME) && found.columns.contains_key(EVENT_TIME);
        let origin = !self.upsert && found.origin()?;
        for (name, column) in &found.columns {
            let ours = columns.contains(name)
                || event_time && name == EVENT_TIME
                || origin && ORIGIN.contains(&&**name);
            ensure!(
                ours || !column.required,
                "the column {name:?} needs a value, but the row has none"
            );
            ensure!(
                !ours || !column.generated,
                "the database makes the values of the column {name:?} itself"
            );
        }
        if self.upsert {
            for name in &columns[..keys] {
                found.columns[name].fits_key(name)?;
            }
            found.check_unique(&tx, &relation, &columns[..keys]).await?;
        }

        // The types as the driver knows them, with the cases of enums.
        let all = tx
            .prepare(&format!("SELECT {} FROM {relation}", list(&columns)))
            .await?;
        let both = key.columns.iter_mut().chain(&mut value.columns);
        for (field, column) in both.zip(all.columns()) {
            let (name, ty) = (column.name(), column.type_());
            ensure!(
                !matches!(ty.kind(), Kind::Array(_) | Kind::Composite(_)),
                "the column {name:?} is a {ty}, but lists and composite types are not supported. Use \
                 `jsonb` and `#[row(json)]`"
            );
            ensure!(
                (field.accepts)(ty),
                "the column {name:?} is a {ty}, and a {} does not fit",
                field.rust
            );
            field.cells = Array::new(ty.clone());
        }
        if event_time {
            let sql = format!("SELECT {EVENT_TIME} FROM {relation}");
            let ty = tx.prepare(&sql).await?.columns()[0].type_().clone();
            ensure!(
                ty == Type::TIMESTAMPTZ,
                "the column {EVENT_TIME:?} is a {ty}, and has to be a timestamptz"
            );
        }
        tx.commit().await?;

        let types: Vec<_> = key.columns.iter().chain(&value.columns).collect();
        let types: Vec<_> = types.iter().map(|c| c.cells.ty.clone()).collect();
        let sql = Sql::new(&relation, &columns, keys, &types, event_time);
        let shape = self.shape;
        let table = Table {
            upsert: self.upsert,
            origin,
            event_time,
            key,
            value,
            write_key: K::write_columns,
            write_value: Arc::new(move |v, to| shape.write(v, to)),
            insert: match (self.upsert, origin) {
                (true, _) => sql.upsert(),
                (false, true) => sql.append_with_origin(),
                (false, false) => sql.append(),
            },
            delete: sql.delete(),
        };
        Ok(PostgresSink::new(&self.db, &self.name, Write::Table(table)))
    }
}

fn names(row: &Pg, single: Option<&str>, default: &str) -> Result<Vec<String>> {
    if let [column] = &row.columns[..]
        && column.name.is_none()
    {
        return Ok(vec![single.unwrap_or(default).to_string()]);
    }
    ensure!(
        single.is_none(),
        "the {default} is a struct, and its fields are the names of the columns"
    );
    let name = |c: &crate::columns::Column| c.name.map(str::to_string);
    let names: Option<_> = row.columns.iter().map(name).collect();
    names.with_context(|| format!("a column of the {default} has no name"))
}

/// The first one that fits a Rust type is used when a table is created. `u32` and `i8` would be `oid` and
/// `"char"`, which nobody wants.
const USUAL: [Type; 17] = [
    Type::BOOL,
    Type::INT2,
    Type::INT4,
    Type::INT8,
    Type::FLOAT4,
    Type::FLOAT8,
    Type::NUMERIC,
    Type::TEXT,
    Type::BYTEA,
    Type::TIMESTAMPTZ,
    Type::TIMESTAMP,
    Type::DATE,
    Type::TIME,
    Type::UUID,
    Type::JSONB,
    Type::INET,
    Type::MACADDR,
];

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn list(columns: &[String]) -> String {
    let quoted: Vec<_> = columns.iter().map(|c| quote(c)).collect();
    quoted.join(", ")
}

/// The columns that a table has.
struct Found {
    columns: BTreeMap<String, FoundColumn>,
}

struct FoundColumn {
    ty: String,
    /// An insert has to give a value.
    required: bool,
    generated: bool,
    /// Whether text that is equal has the same bytes.
    exact: bool,
}

impl FoundColumn {
    fn fits_key(&self, name: &str) -> Result<()> {
        ensure!(
            self.exact && !matches!(&*self.ty, "citext" | "bpchar" | "name"),
            "two different keys can be equal in the column {name:?}. Use `text` with an ordinary collation"
        );
        Ok(())
    }
}

impl Found {
    async fn load(tx: &Transaction<'_>, relation: &str) -> Result<Self> {
        let rows = tx
            .query(
                "SELECT a.attname::text, t.typname::text,
                        a.attnotnull AND NOT a.atthasdef AND a.attidentity = '',
                        a.attgenerated <> '' OR a.attidentity = 'a',
                        COALESCE(c.collisdeterministic, true)
                 FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
                 LEFT JOIN pg_collation c ON c.oid = a.attcollation
                 WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped",
                &[&relation],
            )
            .await?;
        let columns = rows.iter().map(|r| {
            let column = FoundColumn {
                ty: r.get(1),
                required: r.get(2),
                generated: r.get(3),
                exact: r.get(4),
            };
            (r.get(0), column)
        });
        Ok(Self {
            columns: columns.collect(),
        })
    }

    /// Whether the table has the columns that say where a row comes from. Not needed for exactly-once.
    fn origin(&self) -> Result<bool> {
        let has = ORIGIN.map(|c| self.columns.contains_key(c));
        ensure!(
            has == [has[0]; 3],
            "a table has all of the columns {}, or none of them",
            ORIGIN.join(", ")
        );
        Ok(has[0])
    }

    async fn check_unique(
        &self,
        tx: &Transaction<'_>,
        relation: &str,
        key: &[String],
    ) -> Result<()> {
        let unique: bool = tx
            .query_one(
                "SELECT EXISTS (
                    SELECT FROM pg_index i
                    WHERE i.indrelid = to_regclass($1) AND i.indisunique AND i.indimmediate AND i.indisvalid
                      AND i.indpred IS NULL AND i.indexprs IS NULL AND i.indnkeyatts = cardinality($2::text[])
                      AND $2::text[] <@ ARRAY(
                          SELECT a.attname::text FROM generate_series(0, i.indnkeyatts - 1) n
                          JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[n]))",
                &[&relation, &key],
            )
            .await?
            .get(0);
        ensure!(
            unique,
            "the primary key or a unique index has to be exactly ({})",
            list(key)
        );
        Ok(())
    }
}

/// The statements. Each column is a parameter with an array.
struct Sql<'a> {
    relation: &'a str,
    columns: Vec<String>,
    keys: usize,
    types: Vec<String>,
}

impl<'a> Sql<'a> {
    fn new(
        relation: &'a str,
        columns: &[String],
        keys: usize,
        types: &[Type],
        event_time: bool,
    ) -> Self {
        let mut columns: Vec<_> = columns.iter().map(|c| quote(c)).collect();
        let name = |ty: &Type| format!("{}.{}", quote(ty.schema()), quote(ty.name()));
        let mut types: Vec<_> = types.iter().map(name).collect();
        if event_time {
            columns.push(EVENT_TIME.into());
            types.push("timestamptz".into());
        }
        Self {
            relation,
            columns,
            keys,
            types,
        }
    }

    /// `UNNEST($1::text[], ..)`, where `first` is the number of the first parameter.
    fn unnest(&self, first: usize, n: usize) -> String {
        let arrays = self.types[..n].iter().enumerate();
        let arrays: Vec<_> = arrays
            .map(|(i, ty)| format!("${}::{ty}[]", first + i))
            .collect();
        format!("UNNEST({})", arrays.join(", "))
    }

    fn append(&self) -> String {
        format!(
            "INSERT INTO {} ({}) SELECT * FROM {}",
            self.relation,
            self.columns.join(", "),
            self.unnest(1, self.types.len())
        )
    }

    fn append_with_origin(&self) -> String {
        let cells: Vec<_> = (0..self.types.len()).map(|i| format!("c{i}")).collect();
        let cells = cells.join(", ");
        format!(
            "INSERT INTO {} (writer, checkpoint, ordinal, {})
             SELECT $1::int, $2::bigint, ordinal, {cells}
             FROM {} WITH ORDINALITY AS r({cells}, ordinal)",
            self.relation,
            self.columns.join(", "),
            self.unnest(3, self.types.len())
        )
    }

    fn upsert(&self) -> String {
        let set = self.columns[self.keys..].iter();
        let set: Vec<_> = set.map(|c| format!("{c} = EXCLUDED.{c}")).collect();
        format!(
            "{} ON CONFLICT ({}) DO UPDATE SET {}",
            self.append(),
            self.columns[..self.keys].join(", "),
            set.join(", ")
        )
    }

    fn delete(&self) -> String {
        let keys = &self.columns[..self.keys];
        let cells: Vec<_> = (0..self.keys).map(|i| format!("c{i}")).collect();
        let same = keys.iter().zip(&cells);
        let same: Vec<_> = same.map(|(k, c)| format!("t.{k} = r.{c}")).collect();
        format!(
            "DELETE FROM {} t USING {} AS r({}) WHERE {}",
            self.relation,
            self.unnest(1, self.keys),
            cells.join(", "),
            same.join(" AND ")
        )
    }
}

type WriteValue<V> = dyn Fn(&V, &mut Pg) -> Result<()> + Send + Sync;

/// A table that fits.
pub(crate) struct Table<K, V> {
    pub upsert: bool,
    origin: bool,
    event_time: bool,
    key: Pg,
    value: Pg,
    write_key: fn(&K, &mut Pg) -> Result<()>,
    write_value: Arc<WriteValue<V>>,
    insert: String,
    delete: String,
}

/// Rows in the format of Postgres.
pub(crate) struct Batch {
    key: Pg,
    value: Pg,
    times: Array,
    deleted: Pg,
}

impl<K: Key, V: Value> Table<K, V> {
    pub fn batch(&self, items: &[SinkRecord<K, V>]) -> Result<Batch> {
        let mut batch = Batch {
            key: self.key.empty(),
            value: self.value.empty(),
            times: Array::new(Type::TIMESTAMPTZ),
            deleted: self.key.empty(),
        };
        let mut add = |row: &SinkRecord<K, V>| -> Result<()> {
            let keys = match row.value {
                Some(_) => &mut batch.key,
                None => &mut batch.deleted,
            };
            (self.write_key)(&row.key, keys)?;
            keys.end_row()?;
            if let Some(value) = &row.value {
                (self.write_value)(value, &mut batch.value)?;
                batch.value.end_row()?;
                batch.times.push_time(row.timestamp);
            }
            Ok(())
        };
        if self.upsert {
            newest(items).try_for_each(&mut add)?;
        } else {
            ensure!(
                items.iter().all(|row| row.value.is_some()),
                "an append row has no value"
            );
            items.iter().try_for_each(&mut add)?;
        }
        let mut keys = batch.key.columns.iter().chain(&batch.deleted.columns);
        ensure!(
            !self.upsert || keys.all(|c| !c.cells.nulls),
            "a key cannot be NULL"
        );
        Ok(batch)
    }

    pub async fn write(
        &self,
        tx: &Transaction<'_>,
        writer: i32,
        checkpoint: i64,
        batch: &Batch,
    ) -> Result<()> {
        let mut args: Vec<&(dyn ToSql + Sync)> = Vec::new();
        let deleted = batch.deleted.columns.iter().map(|c| &c.cells);
        if deleted.clone().any(|c| c.len() > 0) {
            args.extend(deleted.map(|c| c as &(dyn ToSql + Sync)));
            let sql = tx.prepare_cached(&self.delete).await?;
            tx.execute(&sql, &args).await?;
            args.clear();
        }
        if batch.times.len() == 0 {
            return Ok(());
        }
        if self.origin {
            args.extend([&writer as &(dyn ToSql + Sync), &checkpoint]);
        }
        for column in batch.key.columns.iter().chain(&batch.value.columns) {
            args.push(&column.cells);
        }
        if self.event_time {
            args.push(&batch.times);
        }
        let sql = tx.prepare_cached(&self.insert).await?;
        tx.execute(&sql, &args).await?;
        Ok(())
    }
}
