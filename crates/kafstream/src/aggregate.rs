//! Aggregations that can be used more than once, and with windows of any kind.
//!
//! ```
//! # use kafstream::{Json, Topic, Topology, Tumbling};
//! # use std::time::Duration;
//! use kafstream::aggregate::{avg, count, max};
//! # #[derive(Json, serde::Serialize, serde::Deserialize, Clone)]
//! # struct Order { cents: i64 }
//! # const ORDERS: Topic<String, Order> = Topic::new("orders");
//! # const LARGEST: Topic<String, i64> = Topic::new("largest");
//! # let t = Topology::new("app");
//! let orders = t.stream(ORDERS);
//! orders.clone().aggregate_with("largest", max(|o: &Order| o.cents)).to(LARGEST);
//! orders
//!     .window(Tumbling::new(Duration::from_hours(1)))
//!     .aggregate_with("average", avg(|o: &Order| o.cents as f64));
//! ```

use std::cmp::Reverse;

use anyhow::{Context, bail};
use bytes::{Buf, BufMut, BytesMut};

use crate::{Result, Value, ValueSchema};

/// How to make one result from many values.
///
/// ```
/// use kafstream::{Aggregate, Json, Result, testing};
/// use serde::{Deserialize, Serialize};
///
/// /// What is kept, which is not the same as the result.
/// #[derive(Json, Serialize, Deserialize, Default)]
/// struct Seen {
///     lowest: Option<i64>,
///     highest: Option<i64>,
/// }
///
/// struct Spread;
///
/// impl Aggregate<i64> for Spread {
///     type State = Seen;
///     type Out = i64;
///
///     fn add(&self, seen: &mut Seen, n: i64) -> Result<()> {
///         let one = Seen { lowest: Some(n), highest: Some(n) };
///         self.merge(seen, one)
///     }
///
///     fn merge(&self, seen: &mut Seen, later: Seen) -> Result<()> {
///         seen.lowest = seen.lowest.into_iter().chain(later.lowest).min();
///         seen.highest = seen.highest.max(later.highest);
///         Ok(())
///     }
///
///     fn result(&self, seen: &Seen) -> i64 {
///         seen.highest.unwrap_or(0) - seen.lowest.unwrap_or(0)
///     }
/// }
///
/// // In a test: it does not matter how the values are split.
/// testing::check_aggregate(&Spread, &[3, -1, 7, 7, 0]);
/// ```
///
/// It must not matter how the values are split: adding all of them gives the same state as adding some, adding the
/// others to an empty state, and merging both. The compiler cannot check that, but
/// [`testing::check_aggregate`](crate::testing::check_aggregate) can.
pub trait Aggregate<In>: Send + Sync + 'static {
    /// What is kept for each key.
    type State: Value + Default;
    /// What comes out. It has to be a [`Value`] only if it goes to a topic.
    type Out: Send + 'static;

    /// Errors follow [`OnError`](crate::OnError). For ticks and held-back results such as `closed()`, they fail the task.
    fn add(&self, state: &mut Self::State, value: In) -> Result<()>;

    /// Joins the state with that of later values.
    fn merge(&self, state: &mut Self::State, later: Self::State) -> Result<()>;

    fn result(&self, state: &Self::State) -> Self::Out;
}

/// An aggregation that can also take back a value, for tables that are grouped by another key. See
/// [`Table::group_by`](crate::Table::group_by).
///
/// Adding a value and taking it back must not change anything, and the order of the values must not matter.
/// [`testing::check_reversible`](crate::testing::check_reversible) can check that.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot take back a value",
    note = "the largest value of a group is not known any more if it is taken back, so `max` and others do not work \
            here; implement `Reversible` for a type that remembers enough"
)]
pub trait Reversible<In>: Aggregate<In> {
    /// Takes back a value that was added before.
    fn remove(&self, state: &mut Self::State, value: In) -> Result<()>;
}

/// The state of a group of keys, see [`Table::group_by`](crate::Table::group_by).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Group<S> {
    /// How many keys are in it. A group without any is deleted.
    pub members: u64,
    pub state: S,
}

impl<S: Value> Value for Group<S> {
    fn write(&self, out: &mut BytesMut) {
        out.put_u64(self.members);
        self.state.write(out);
    }

    fn read(bytes: &[u8]) -> Result<Self> {
        let (members, state) = bytes.split_first_chunk().context("a group is cut off")?;
        Ok(Group {
            members: u64::from_be_bytes(*members),
            state: S::read(state)?,
        })
    }

    fn schema() -> ValueSchema {
        ValueSchema::Group(Box::new(S::schema()))
    }
}

/// The number of values.
pub fn count() -> Count {
    Count
}

pub struct Count;

impl<In> Aggregate<In> for Count {
    type State = u64;
    type Out = u64;

    fn add(&self, n: &mut u64, _: In) -> Result<()> {
        *n += 1;
        Ok(())
    }

    fn merge(&self, n: &mut u64, later: u64) -> Result<()> {
        *n += later;
        Ok(())
    }

    fn result(&self, n: &u64) -> u64 {
        *n
    }
}

impl<In> Reversible<In> for Count {
    fn remove(&self, n: &mut u64, _: In) -> Result<()> {
        *n = n.checked_sub(1).context("there is nothing to take back")?;
        Ok(())
    }
}

/// A type that can be summed up.
pub trait Number: Value + Copy + Default {
    /// `None` if the result does not fit.
    fn plus(self, other: Self) -> Option<Self>;

    /// The reverse of it.
    fn minus(self, other: Self) -> Option<Self>;
}

macro_rules! whole_numbers {
    ($($t:ty),*) => {$(
        impl Number for $t {
            fn plus(self, other: Self) -> Option<Self> {
                self.checked_add(other)
            }

            fn minus(self, other: Self) -> Option<Self> {
                self.checked_sub(other)
            }
        }
    )*};
}
whole_numbers!(i32, i64, u32, u64);

macro_rules! floats {
    ($($t:ty),*) => {$(
        impl Number for $t {
            fn plus(self, other: Self) -> Option<Self> {
                Some(self + other)
            }

            fn minus(self, other: Self) -> Option<Self> {
                Some(self - other)
            }
        }
    )*};
}
floats!(f32, f64);

/// The sum of a number in each value. Overflow is an [`Aggregate::add`] error; see [`OnError`](crate::OnError).
///
/// Sums of `f64` depend a little on the order of the values, because they are rounded. Use whole numbers for money.
pub fn sum<F>(of: F) -> Sum<F> {
    Sum(of)
}

pub struct Sum<F>(F);

impl<In, N: Number, F: Fn(&In) -> N + Send + Sync + 'static> Aggregate<In> for Sum<F> {
    type State = N;
    type Out = N;

    fn add(&self, sum: &mut N, value: In) -> Result<()> {
        *sum = sum.plus((self.0)(&value)).context("the sum is too large")?;
        Ok(())
    }

    fn merge(&self, sum: &mut N, later: N) -> Result<()> {
        *sum = sum.plus(later).context("the sum is too large")?;
        Ok(())
    }

    fn result(&self, sum: &N) -> N {
        *sum
    }
}

impl<In, N: Number, F: Fn(&In) -> N + Send + Sync + 'static> Reversible<In> for Sum<F> {
    fn remove(&self, sum: &mut N, value: In) -> Result<()> {
        let less = sum.minus((self.0)(&value));
        *sum = less.context("the sum is too small")?;
        Ok(())
    }
}

/// The average of a number in each value.
pub fn avg<F>(of: F) -> Avg<F> {
    Avg(of)
}

pub struct Avg<F>(F);

/// Averages cannot be merged, but this can.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Mean {
    pub sum: f64,
    pub count: u64,
}

impl Value for Mean {
    fn write(&self, out: &mut BytesMut) {
        out.put_f64(self.sum);
        out.put_u64(self.count);
    }

    fn read(mut bytes: &[u8]) -> Result<Self> {
        if bytes.len() != 16 {
            bail!("a mean has 16 bytes, not {}", bytes.len());
        }
        Ok(Mean {
            sum: bytes.get_f64(),
            count: bytes.get_u64(),
        })
    }

    fn schema() -> ValueSchema {
        let number = |name: &str, t: &str| (name.to_string(), t.to_string());
        ValueSchema::Numbers(vec![number("sum", "f64"), number("count", "u64")])
    }
}

impl<In, F: Fn(&In) -> f64 + Send + Sync + 'static> Aggregate<In> for Avg<F> {
    type State = Mean;
    type Out = f64;

    fn add(&self, mean: &mut Mean, value: In) -> Result<()> {
        mean.sum += (self.0)(&value);
        mean.count += 1;
        Ok(())
    }

    fn merge(&self, mean: &mut Mean, later: Mean) -> Result<()> {
        mean.sum += later.sum;
        mean.count += later.count;
        Ok(())
    }

    fn result(&self, mean: &Mean) -> f64 {
        mean.sum / mean.count as f64
    }
}

impl<In, F: Fn(&In) -> f64 + Send + Sync + 'static> Reversible<In> for Avg<F> {
    fn remove(&self, mean: &mut Mean, value: In) -> Result<()> {
        mean.sum -= (self.0)(&value);
        let less = mean.count.checked_sub(1);
        mean.count = less.context("there is nothing to take back")?;
        Ok(())
    }
}

/// Values one after the other, each with its length.
#[derive(Debug, Clone, PartialEq)]
pub struct List<T>(pub Vec<T>);

impl<T> Default for List<T> {
    fn default() -> Self {
        List(Vec::new())
    }
}

impl<T: Value> Value for List<T> {
    fn write(&self, out: &mut BytesMut) {
        for value in &self.0 {
            write_with_len(value, out);
        }
    }

    fn read(bytes: &[u8]) -> Result<Self> {
        let all = list_of(bytes)?.into_iter().map(T::read);
        Ok(List(all.collect::<Result<_>>()?))
    }

    fn schema() -> ValueSchema {
        ValueSchema::List(Box::new(T::schema()))
    }
}

pub(crate) fn write_with_len<C>(value: &impl Value<C>, out: &mut BytesMut) {
    let at = out.len();
    out.put_u32(0);
    value.write(out);
    let len = u32::try_from(out.len() - at - 4).expect("a value has less than 4 GiB");
    out[at..at + 4].copy_from_slice(&len.to_be_bytes());
}

pub(crate) fn take_with_len<'a>(bytes: &mut &'a [u8]) -> Result<&'a [u8]> {
    let (len, rest) = bytes.split_first_chunk().context("no length")?;
    let len = u32::from_be_bytes(*len) as usize;
    let (value, rest) = rest.split_at_checked(len).context("a value is cut off")?;
    *bytes = rest;
    Ok(value)
}

/// The encoded values of a list.
pub fn list_of(mut bytes: &[u8]) -> Result<Vec<&[u8]>> {
    let mut all = Vec::new();
    while !bytes.is_empty() {
        all.push(take_with_len(&mut bytes)?);
    }
    Ok(all)
}

/// The smallest of something in each value.
pub fn min<F>(of: F) -> Min<F> {
    Min(of)
}

/// The largest of something in each value.
pub fn max<F>(of: F) -> Max<F> {
    Max(of)
}

pub struct Min<F>(F);
pub struct Max<F>(F);

macro_rules! best {
    ($name:ident, $better:expr) => {
        impl<In, T, F> Aggregate<In> for $name<F>
        where
            T: Value + Ord + Clone,
            F: Fn(&In) -> T + Send + Sync + 'static,
        {
            /// At most one.
            type State = List<T>;
            type Out = T;

            fn add(&self, best: &mut List<T>, value: In) -> Result<()> {
                let one = List(vec![(self.0)(&value)]);
                Aggregate::<In>::merge(self, best, one)
            }

            fn merge(&self, best: &mut List<T>, mut later: List<T>) -> Result<()> {
                let better: fn(&T, &T) -> bool = $better;
                match (best.0.first_mut(), later.0.pop()) {
                    (None, Some(new)) => best.0.push(new),
                    (Some(old), Some(new)) if better(&new, old) => *old = new,
                    _ => {}
                }
                Ok(())
            }

            fn result(&self, best: &List<T>) -> T {
                best.0.first().expect("there is a value").clone()
            }
        }
    };
}
best!(Min, |new, old| new < old);
best!(Max, |new, old| new > old);

/// The `n` largest of something in the values, the largest one first.
pub fn largest<F>(n: usize, of: F) -> Largest<F> {
    Largest { n, of }
}

pub struct Largest<F> {
    n: usize,
    of: F,
}

impl<In, T, F> Aggregate<In> for Largest<F>
where
    T: Value + Ord + Clone,
    F: Fn(&In) -> T + Send + Sync + 'static,
{
    type State = List<T>;
    type Out = Vec<T>;

    fn add(&self, all: &mut List<T>, value: In) -> Result<()> {
        Aggregate::<In>::merge(self, all, List(vec![(self.of)(&value)]))
    }

    fn merge(&self, all: &mut List<T>, later: List<T>) -> Result<()> {
        for new in later.0 {
            let at = all.0.partition_point(|old| Reverse(old) <= Reverse(&new));
            if at < self.n {
                all.0.insert(at, new);
                all.0.truncate(self.n);
            }
        }
        Ok(())
    }

    fn result(&self, all: &List<T>) -> Vec<T> {
        all.0.clone()
    }
}
