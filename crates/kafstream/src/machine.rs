//! What the process may use: from the cgroup of its container, or of the whole machine.

#[cfg(target_os = "macos")]
mod macos;
#[cfg(target_os = "macos")]
pub(crate) use macos::{Container, all_cpus};

#[cfg(any(target_os = "macos", test))]
fn mac_room(
    host: Option<(u64, u64)>,
    footprint: Option<u64>,
    held: u64,
    most: Option<u64>,
) -> Room {
    let used = footprint.unwrap_or(held);
    let limit = match host {
        Some((total, available)) => used.saturating_add(available).min(total),
        None => 2 << 30,
    };
    let limit = most.filter(|&n| n > 0).map_or(limit, |n| n.min(limit));
    Room { limit, used }
}

#[cfg(not(target_os = "macos"))]
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Room {
    /// Memory budget for the whole process, in bytes.
    pub limit: u64,
    pub used: u64,
}

pub trait Machine: Send + Sync {
    /// `held` is what the stores have counted, for simulations.
    fn memory(&self, held: u64) -> Room;

    /// How many threads can run at the same time. `None` if that does not change.
    fn cpus(&self) -> Option<usize> {
        None
    }

    /// Only to show it.
    fn cpu_use(&self) -> Option<CpuUse> {
        None
    }
}

/// How much of the CPUs this process has used since it started, in seconds.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CpuUse {
    pub used: f64,
    /// How long Linux has stopped it, because it wanted more than its limit.
    pub throttled: f64,
    /// CPUs that the container may use, or all.
    pub limit: f64,
}

#[cfg(not(target_os = "macos"))]
/// The real one.
pub(crate) struct Container {
    root: PathBuf,
    /// The cgroup of this process and those above it, as directories.
    v2: Vec<PathBuf>,
    /// What the user has set.
    most: Option<u64>,
}

#[cfg(not(target_os = "macos"))]
impl Container {
    pub fn new(most: Option<u64>) -> Self {
        Self::at(Path::new("/"), most)
    }

    fn at(root: &Path, most: Option<u64>) -> Self {
        let top = root.join("sys/fs/cgroup");
        let own = std::fs::read_to_string(root.join("proc/self/cgroup")).unwrap_or_default();
        let own = own.lines().find_map(|l| l.strip_prefix("0::/"));
        // In a container, this is most often just "/". It can also be the path outside, which is not there.
        let inner = top.join(own.unwrap_or_default());
        let v2 = match inner.is_dir() {
            true => (inner.ancestors())
                .take_while(|p| p.starts_with(&top))
                .map(Path::to_path_buf)
                .collect(),
            false => vec![top],
        };
        Container {
            root: root.to_path_buf(),
            v2,
            most,
        }
    }

    /// The tightest limit of all cgroups, and what is used of it.
    fn cgroup(&self) -> Option<Room> {
        let v2 = self.v2.iter().filter_map(|dir| {
            let limit = number(&dir.join("memory.max"))?;
            let used = number(&dir.join("memory.current"))?;
            let stat = std::fs::read_to_string(dir.join("memory.stat")).unwrap_or_default();
            // Linux drops pages of files when it needs the memory, but not those in a tmpfs.
            let files = field(&stat, "file").saturating_sub(field(&stat, "shmem"));
            Some(Room {
                limit,
                used: used.saturating_sub(files),
            })
        });
        v2.min_by_key(|r| r.limit).or_else(|| {
            let dir = self.root.join("sys/fs/cgroup/memory");
            let limit = number(&dir.join("memory.limit_in_bytes"))?;
            let used = number(&dir.join("memory.usage_in_bytes"))?;
            let stat = std::fs::read_to_string(dir.join("memory.stat")).unwrap_or_default();
            let files = field(&stat, "total_cache").saturating_sub(field(&stat, "total_shmem"));
            Some(Room {
                limit,
                used: used.saturating_sub(files),
            })
        })
    }

    fn cpu_limit(&self) -> Option<f64> {
        let v2 = self.v2.iter().filter_map(|dir| {
            let max = std::fs::read_to_string(dir.join("cpu.max")).ok()?;
            let (quota, period) = max.trim().split_once(' ')?;
            Some(quota.parse::<f64>().ok()? / period.parse::<f64>().ok()?)
        });
        v2.min_by(f64::total_cmp).or_else(|| {
            let dir = self.root.join("sys/fs/cgroup/cpu");
            // Without a limit it is -1.
            let quota = number(&dir.join("cpu.cfs_quota_us"))? as f64;
            Some(quota / number(&dir.join("cpu.cfs_period_us"))? as f64)
        })
    }
}

#[cfg(not(target_os = "macos"))]
impl Machine for Container {
    fn memory(&self, _: u64) -> Room {
        let info = std::fs::read_to_string(self.root.join("proc/meminfo")).unwrap_or_default();
        let (all, free) = (
            field(&info, "MemTotal:") << 10,
            field(&info, "MemAvailable:") << 10,
        );
        let status =
            std::fs::read_to_string(self.root.join("proc/self/status")).unwrap_or_default();
        let own = field(&status, "RssAnon:") << 10;
        // Others need some of the machine too, so without a limit it is what they leave.
        let machine = Room {
            limit: (own + free).min(all),
            used: own,
        };
        let set = self.most.map(|limit| Room { limit, used: own });
        let rooms = [self.cgroup(), Some(machine), set];
        let least = rooms.into_iter().flatten().filter(|r| r.limit > 0);
        // Not on Linux: as if there were 2 GB.
        let unknown = Room {
            limit: 2 << 30,
            used: 0,
        };
        least
            .min_by_key(|r| r.limit.saturating_sub(r.used))
            .unwrap_or(unknown)
    }

    fn cpus(&self) -> Option<usize> {
        let limit = self.cpu_limit().unwrap_or(f64::MAX);
        Some(limit.round().clamp(1.0, 1024.0) as usize)
    }

    fn cpu_use(&self) -> Option<CpuUse> {
        let stat = std::fs::read_to_string(self.root.join("proc/self/stat")).ok()?;
        // The name before it can have spaces.
        let mut ticks = stat.rsplit_once(')')?.1.split_whitespace().skip(11);
        let mut next = || ticks.next()?.parse::<f64>().ok();
        // Linux counts in hundredths of a second here, on every machine.
        let used = (next()? + next()?) / 100.0;
        let of = |dir: &PathBuf| {
            let stat = std::fs::read_to_string(dir.join("cpu.stat")).unwrap_or_default();
            field(&stat, "throttled_usec")
        };
        let throttled = self.v2.iter().map(of).max().unwrap_or(0) as f64 / 1e6;
        let limit = self.cpu_limit().unwrap_or(f64::MAX);
        Some(CpuUse {
            used,
            throttled,
            limit: limit.min(all_cpus() as f64),
        })
    }
}

#[cfg(not(target_os = "macos"))]
fn number(path: &Path) -> Option<u64> {
    std::fs::read_to_string(path).ok()?.trim().parse().ok()
}

#[cfg(not(target_os = "macos"))]
fn field(text: &str, name: &str) -> u64 {
    let line = text.lines().find_map(|l| {
        let mut words = l.split_whitespace();
        (words.next()? == name).then(|| words.next())?
    });
    line.and_then(|n| n.parse().ok()).unwrap_or(0)
}

#[cfg(not(target_os = "macos"))]
/// All CPUs that the process may run on, whatever the limit of the container is now.
pub(crate) fn all_cpus() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let mask = status.lines().find_map(|l| l.strip_prefix("Cpus_allowed:"));
    let count = mask.map_or(0, |m| {
        let digits = m.chars().filter_map(|c| c.to_digit(16));
        digits.map(u32::count_ones).sum::<u32>() as usize
    });
    match count {
        0 => std::thread::available_parallelism().map_or(4, usize::from),
        n => n,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GB: u64 = 1 << 30;

    #[test]
    fn mac_memory_caps_and_missing_samples() {
        let host = Some((16 * GB, 5 * GB));
        let own = Some(2 * GB);
        let room = |limit, used| Room { limit, used };
        assert_eq!(mac_room(host, own, GB, None), room(7 * GB, 2 * GB));
        assert_eq!(mac_room(host, own, GB, Some(GB)), room(GB, 2 * GB));
        assert_eq!(mac_room(host, own, GB, Some(9 * GB)), room(7 * GB, 2 * GB));
        assert_eq!(mac_room(host, None, GB, None), room(6 * GB, GB));
        assert_eq!(mac_room(None, own, GB, None), room(2 * GB, 2 * GB));
        assert_eq!(mac_room(None, None, GB, Some(GB)), room(GB, GB));
        assert_eq!(
            mac_room(Some((8 * GB, 7 * GB)), own, 0, None),
            room(8 * GB, 2 * GB)
        );
        assert_eq!(
            mac_room(Some((8 * GB, 0)), own, 0, None),
            room(2 * GB, 2 * GB)
        );
    }

    #[cfg(not(target_os = "macos"))]
    fn files(name: &str, files: &[(&str, &str)]) -> PathBuf {
        let root = std::env::temp_dir().join(format!("kstreams-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let machine = [
            (
                "proc/meminfo",
                "MemTotal: 16777216 kB\nMemFree: 1 kB\nMemAvailable: 8388608 kB\n",
            ),
            ("proc/self/status", "RssAnon:\t  1048576 kB\n"),
        ];
        for (path, text) in machine.iter().chain(files) {
            let path = root.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        }
        root
    }

    #[cfg(not(target_os = "macos"))]
    #[test]
    fn the_tightest_limit_counts() {
        let root = files(
            "v2",
            &[
                ("proc/self/cgroup", "0::/pod/app\n"),
                ("sys/fs/cgroup/pod/memory.max", "3221225472\n"),
                ("sys/fs/cgroup/pod/memory.current", "2147483648\n"),
                (
                    "sys/fs/cgroup/pod/memory.stat",
                    "anon 5\nfile 1073741824\nshmem 0\n",
                ),
                ("sys/fs/cgroup/pod/cpu.max", "250000 100000\n"),
                (
                    "sys/fs/cgroup/pod/cpu.stat",
                    "usage_usec 9\nthrottled_usec 1500000\n",
                ),
                (
                    "proc/self/stat",
                    "7 (my (app) S 1 7 7 0 -1 4194560 1 2 3 4 250 50 6 7",
                ),
                ("sys/fs/cgroup/pod/app/memory.max", "max\n"),
                ("sys/fs/cgroup/pod/app/memory.current", "1\n"),
                ("sys/fs/cgroup/pod/app/cpu.max", "max 100000\n"),
            ],
        );
        let room = |limit, used| Room { limit, used };
        let c = Container::at(&root, None);
        assert_eq!(c.memory(0), room(3 * GB, GB));
        assert_eq!(c.cpus(), Some(3));
        let cpu = c.cpu_use().unwrap();
        assert_eq!((cpu.used, cpu.throttled), (3.0, 1.5));
        // It changes while we run.
        std::fs::write(root.join("sys/fs/cgroup/pod/memory.max"), "4294967296").unwrap();
        std::fs::write(root.join("sys/fs/cgroup/pod/cpu.max"), "max 100000").unwrap();
        assert_eq!(c.memory(0), room(4 * GB, GB));
        assert_eq!(c.cpus(), Some(1024));
        let set = Container::at(&root, Some(2 * GB));
        assert_eq!(set.memory(0), room(2 * GB, GB));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(not(target_os = "macos"))]
    #[test]
    fn old_cgroups_and_none_at_all() {
        let v1 = files(
            "v1",
            &[
                ("proc/self/cgroup", "4:memory:/docker/x\n"),
                ("sys/fs/cgroup/memory/memory.limit_in_bytes", "1073741824"),
                ("sys/fs/cgroup/memory/memory.usage_in_bytes", "600"),
                (
                    "sys/fs/cgroup/memory/memory.stat",
                    "cache 1\ntotal_cache 100\ntotal_shmem 1\n",
                ),
                ("sys/fs/cgroup/cpu/cpu.cfs_quota_us", "-1"),
                ("sys/fs/cgroup/cpu/cpu.cfs_period_us", "100000"),
            ],
        );
        let c = Container::at(&v1, None);
        assert_eq!(
            c.memory(0),
            Room {
                limit: GB,
                used: 501
            }
        );
        assert_eq!(c.cpus(), Some(1024));
        std::fs::remove_dir_all(v1).unwrap();
        // Of 16 GB, others leave 8, and we have one of those that are used.
        let none = files("none", &[]);
        let c = Container::at(&none, None);
        assert_eq!(
            c.memory(0),
            Room {
                limit: 9 * GB,
                used: GB
            }
        );
        std::fs::remove_dir_all(none).unwrap();
    }
}
