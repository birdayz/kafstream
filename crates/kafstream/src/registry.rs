//! Which stores are in the database of a task, and under which ID.
//!
//! Proven in `proofs/KStreams/Stores.lean`.

use anyhow::{Context, bail, ensure};
use serde::{Deserialize, Serialize};

use crate::Result;
use crate::state::FIRST_STORE;
use crate::topology::StoreInfo;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Registry {
    /// IDs are never used again, because there may be data left of a store that is gone.
    next: u8,
    stores: Vec<Entry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Entry {
    id: u8,
    /// Checkpoint at which it was added. With 0, it has all records of the task.
    since: u64,
    /// Checkpoint at which a version without this store took over.
    left: Option<u64>,
    #[serde(flatten)]
    info: StoreInfo,
}

/// The stores of a task, after it has opened its database.
#[derive(Debug, PartialEq, Eq)]
pub struct OpenStores {
    /// In the order in which they were asked for.
    pub ids: Vec<u8>,
    /// Names of those that were not there before.
    pub new: Vec<String>,
}

impl Default for Registry {
    fn default() -> Self {
        Registry {
            next: FIRST_STORE,
            stores: Vec::new(),
        }
    }
}

impl Registry {
    pub fn find(&self, name: &str) -> Option<(u8, &StoreInfo)> {
        let entry = self.stores.iter().find(|s| s.info.name == name)?;
        Some((entry.id, &entry.info))
    }

    /// What the list becomes if a version with these stores takes over after the checkpoint `epoch`.
    ///
    /// `left` is only set, and nothing is removed, so that nothing is lost if this version ends before its first
    /// checkpoint.
    pub fn open(&self, epoch: u64, wanted: &[StoreInfo]) -> Result<(Registry, OpenStores)> {
        let mut now = Registry {
            next: self.next,
            stores: Vec::new(),
        };
        let (mut ids, mut new) = (Vec::new(), Vec::new());
        for info in wanted {
            let before = self.stores.iter().find(|s| s.info.name == info.name);
            let entry = match before {
                Some(e) if e.left.is_none_or(|left| left == epoch) => {
                    ensure!(
                        e.info.key == info.key && e.info.value.same_format(&info.value),
                        "the store {:?} has other types than before: {:?} and {} instead of {:?} and {}. \
                         Give it a new name to start with an empty one",
                        info.name,
                        info.key,
                        info.value,
                        e.info.key,
                        e.info.value
                    );
                    Entry {
                        info: saved(info),
                        left: None,
                        ..*e
                    }
                }
                Some(Entry {
                    since: 0,
                    // With 0 it never had any records, so it can start again.
                    left: Some(left @ 1..),
                    ..
                }) => bail!(
                    "the store {:?} had all records up to checkpoint {left}, but a version without it has \
                     processed those up to {epoch}. Its values would be wrong. Give it a new name to start \
                     with an empty one",
                    info.name
                ),
                _ => {
                    if info.may_be_renamed
                        && let Some(old) = self.renamed(info, epoch, wanted)
                    {
                        bail!(
                            "the store {:?} is new, and {old:?} with the same types is not in the code any more. \
                             If it only got a new name, keep its data with `#[store(name = {old:?})]`. If it is \
                             another one, say so with `#[store(new)]`",
                            info.name
                        );
                    }
                    let id = now.next;
                    now.next = id.checked_add(1).context("too many stores")?;
                    new.push(info.name.clone());
                    Entry {
                        id,
                        since: epoch,
                        left: None,
                        info: saved(info),
                    }
                }
            };
            ids.push(entry.id);
            now.stores.push(entry);
        }
        for e in &self.stores {
            if !wanted.iter().any(|w| w.name == e.info.name) {
                let left = e.left.or(Some(epoch));
                now.stores.push(Entry { left, ..e.clone() });
            }
        }
        Ok((now, OpenStores { ids, new }))
    }

    /// A store that the last version had and this one does not, and that looks the same.
    fn renamed(&self, new: &StoreInfo, epoch: u64, wanted: &[StoreInfo]) -> Option<&str> {
        let gone = |e: &&Entry| {
            epoch > 0
                && e.left.is_none_or(|left| left == epoch)
                && !wanted.iter().any(|w| w.name == e.info.name)
                && e.info.key == new.key
                && e.info.value.same_format(&new.value)
        };
        self.stores.iter().find(gone).map(|e| &e.info.name[..])
    }
}

/// How it is in the database.
fn saved(info: &StoreInfo) -> StoreInfo {
    StoreInfo::new(&info.name, info.key.clone(), info.value.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{KeySchema, ValueSchema};

    fn stores(names: &[&str]) -> Vec<StoreInfo> {
        let info = |name: &&str| {
            StoreInfo::new(*name, KeySchema::Text, ValueSchema::Proto("a.Type".into()))
        };
        names.iter().map(info).collect()
    }

    /// A version with these stores takes over after a checkpoint. Returns the IDs and the new stores.
    fn take_over(registry: &mut Registry, epoch: u64, names: &[&str]) -> (Vec<u8>, Vec<String>) {
        let (now, opened) = registry.open(epoch, &stores(names)).unwrap();
        *registry = now;
        (opened.ids, opened.new)
    }

    #[test]
    fn stores_keep_their_ids() {
        let mut r = Registry::default();
        assert_eq!(take_over(&mut r, 0, &["b"]), (vec![1], vec!["b".into()]));
        assert_eq!(
            take_over(&mut r, 5, &["a", "b"]),
            (vec![2, 1], vec!["a".into()])
        );
        assert_eq!(take_over(&mut r, 6, &["b", "a"]), (vec![1, 2], vec![]));
    }

    /// A version that ends before its first checkpoint has not changed anything.
    #[test]
    fn a_version_without_a_checkpoint_does_no_harm() {
        let mut r = Registry::default();
        take_over(&mut r, 0, &["a", "b"]);
        take_over(&mut r, 57, &["a"]);
        take_over(&mut r, 57, &[]);
        assert_eq!(take_over(&mut r, 57, &["a", "b"]), (vec![1, 2], vec![]));
    }

    /// During a rolling update that adds a store, an old version may get the task back.
    #[test]
    fn a_late_store_that_missed_records_starts_again() {
        let mut r = Registry::default();
        take_over(&mut r, 0, &["a"]);
        take_over(&mut r, 5, &["a", "b"]);
        take_over(&mut r, 6, &["a"]);
        assert_eq!(
            take_over(&mut r, 7, &["a", "b"]),
            (vec![1, 3], vec!["b".into()])
        );
    }

    /// An update that removed a store is taken back. Its totals were right, and must not become wrong.
    #[test]
    fn a_complete_store_that_missed_records_is_an_error() {
        let mut r = Registry::default();
        take_over(&mut r, 0, &["a", "b"]);
        take_over(&mut r, 57, &["a"]);
        take_over(&mut r, 60, &["a"]);
        let error = r.open(80, &stores(&["a", "b"])).unwrap_err().to_string();
        assert!(
            error.contains("checkpoint 57") && error.contains("up to 80"),
            "{error}"
        );
        assert_eq!(
            take_over(&mut r, 80, &["a", "b2"]),
            (vec![1, 3], vec!["b2".into()])
        );
    }

    /// The name of a field is the name of its store. Changing it must not lose the data without a word.
    #[test]
    fn a_new_name_is_noticed() {
        let mut r = Registry::default();
        take_over(&mut r, 0, &["cart.total", "other"]);
        let mut now = stores(&["cart.sum", "other"]);
        // Nothing is lost yet.
        now[0].may_be_renamed = true;
        assert!(r.open(0, &now).is_ok());
        let error = r.open(5, &now).unwrap_err().to_string();
        assert!(
            error.contains("`#[store(name = \"cart.total\")]`"),
            "{error}"
        );
        // It says that it is another one, or the old one is still there, or gone for longer.
        now[0].may_be_renamed = false;
        assert!(r.open(5, &now).is_ok());
        now.extend(stores(&["cart.total"]));
        now[0].may_be_renamed = true;
        assert!(r.open(5, &now).is_ok());
        take_over(&mut r, 5, &["other"]);
        now.pop();
        assert!(r.open(5, &now).is_err());
        assert!(r.open(6, &now).is_ok());
    }

    #[test]
    fn a_new_queue_name_starts_fresh_after_a_format_change() {
        use crate::{Topic, Topology, Value};

        fn queue<V: Value>(name: &str) -> Vec<StoreInfo> {
            let t = Topology::new("app");
            let prices = t.table("prices", Topic::<String, u64>::new("prices"));
            t.stream(Topic::<String, V>::new("items"))
                .join(prices.wait_on_miss(name), |v, _| v)
                .ignore();
            t.subs().unwrap().pop().unwrap().stores
        }

        let (r, _) = Registry::default()
            .open(0, &queue::<u64>("pending"))
            .unwrap();
        let error = r.open(1, &queue::<String>("pending")).unwrap_err();
        assert!(error.to_string().contains("pending.entries"), "{error}");
        for wanted in [queue::<String>("pending2"), queue::<u64>("pending2")] {
            let (now, opened) = r.open(1, &wanted).unwrap();
            assert_eq!(opened.new.len(), 5);
            assert!(opened.new.iter().all(|n| n.starts_with("pending2.")));
            assert_eq!(now.find("prices"), r.find("prices"));
        }
    }

    #[test]
    fn pending_and_matched_formats_are_checked() {
        for wrap in [ValueSchema::Pending, ValueSchema::Matched] {
            let mut queue = stores(&["pending"]);
            let old = queue[0].value.clone();
            queue[0].value = wrap(Box::new(old.clone()));
            let (r, _) = Registry::default().open(0, &queue).unwrap();
            queue[0].value = wrap(Box::new(ValueSchema::Proto("renamed".into())));
            assert!(r.open(1, &queue).is_ok());
            queue[0].value = wrap(Box::new(ValueSchema::Text));
            assert!(r.open(1, &queue).is_err());
            queue[0].value = old;
            assert!(r.open(1, &queue).is_err());
        }
    }

    #[test]
    fn other_types_are_rejected() {
        let (r, _) = Registry::default().open(0, &stores(&["a"])).unwrap();
        let mut other = stores(&["a"]);
        other[0].value = ValueSchema::Proto("b.Renamed".into());
        assert!(r.open(0, &other).is_ok());
        other[0].value = ValueSchema::Text;
        let error = r.open(0, &other).unwrap_err().to_string();
        assert!(error.contains("new name"), "{error}");
        let mut other = stores(&["a"]);
        other[0].key = KeySchema::U64;
        assert!(r.open(0, &other).is_err());
    }

    #[test]
    fn ids_run_out_without_being_used_twice() {
        let mut r = Registry::default();
        for i in FIRST_STORE..u8::MAX {
            assert_eq!(take_over(&mut r, i.into(), &[&format!("s{i}")]).0, [i]);
        }
        assert!(r.open(999, &stores(&["one more"])).is_err());
    }
}
