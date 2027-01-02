//! Darwin reports host memory in pages and the process footprint in bytes.

use super::{CpuUse, Machine, Room, mac_room};

pub(crate) struct Container {
    most: Option<u64>,
}

impl Container {
    pub fn new(most: Option<u64>) -> Self {
        Self { most }
    }
}

pub(crate) fn all_cpus() -> usize {
    std::thread::available_parallelism().map_or(4, usize::from)
}

impl Machine for Container {
    fn memory(&self, held: u64) -> Room {
        mac_room(host_memory(), footprint(), held, self.most)
    }

    fn cpus(&self) -> Option<usize> {
        Some(all_cpus())
    }

    fn cpu_use(&self) -> Option<CpuUse> {
        // SAFETY: rusage is plain data and getrusage writes to the supplied structure.
        let usage = unsafe {
            let mut usage: libc::rusage = std::mem::zeroed();
            if libc::getrusage(libc::RUSAGE_SELF, &mut usage) != 0 {
                return None;
            }
            usage
        };
        let seconds = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
        Some(CpuUse {
            used: seconds(usage.ru_utime) + seconds(usage.ru_stime),
            throttled: 0.0,
            limit: all_cpus() as f64,
        })
    }
}

fn footprint() -> Option<u64> {
    // SAFETY: the flavor selects exactly this integer-only output buffer. Despite the
    // pointer-to-pointer signature, libproc takes the buffer address, not a handle.
    unsafe {
        let mut info: libc::rusage_info_v0 = std::mem::zeroed();
        let result =
            libc::proc_pid_rusage(libc::getpid(), libc::RUSAGE_INFO_V0, (&raw mut info).cast());
        (result == 0).then_some(info.ri_phys_footprint)
    }
}

// libc exposes the Mach host queries but not the matching release.
unsafe extern "C" {
    fn mach_port_deallocate(
        task: libc::mach_port_t,
        name: libc::mach_port_t,
    ) -> libc::kern_return_t;
}

#[allow(deprecated)] // libc recommends mach2 for mach_host_self and mach_task_self.
fn host_memory() -> Option<(u64, u64)> {
    // SAFETY: sysconf takes no pointers. HOST_VM_INFO64_COUNT is the buffer size in
    // Mach integers. Zero the buffer as older kernels may only fill its prefix.
    unsafe {
        let size = libc::sysconf(libc::_SC_PAGESIZE);
        let pages = libc::sysconf(libc::_SC_PHYS_PAGES);
        if size <= 0 || pages <= 0 {
            return None;
        }
        let mut vm: libc::vm_statistics64 = std::mem::zeroed();
        let mut count = libc::HOST_VM_INFO64_COUNT;
        let host = libc::mach_host_self();
        let result =
            libc::host_statistics64(host, libc::HOST_VM_INFO64, (&raw mut vm).cast(), &mut count);
        // Release the send right acquired for this sample, including on failure.
        mach_port_deallocate(libc::mach_task_self(), host);
        if result != libc::KERN_SUCCESS || count < 3 {
            return None;
        }
        // free_count already includes speculative pages.
        let available = u64::from(vm.free_count) + u64::from(vm.inactive_count);
        Some((
            (pages as u64).checked_mul(size as u64)?,
            available.checked_mul(size as u64)?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_this_process() {
        let (total, available) = host_memory().unwrap();
        assert!(total > 0 && available <= total);
        assert!(footprint().unwrap() > 0);
        let machine = Container::new(Some(1));
        let room = machine.memory(0);
        assert_eq!(room.limit, 1);
        assert!(room.used > 0);
        assert!(machine.cpus().unwrap() > 0);
        let cpu = machine.cpu_use().unwrap();
        assert!(cpu.used.is_finite() && cpu.used >= 0.0);
        assert_eq!(cpu.throttled, 0.0);
        assert!(cpu.limit >= 1.0);
    }
}
