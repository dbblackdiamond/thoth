//! Where the process spends CPU, disk and heap, for the soak's per-tick columns: CPU seconds per
//! thread group (named by thread name), the process's disk bytes and CPU seconds, the
//! allocator's heap, and, through [`CountingFs`], the bytes each thread group moved through the
//! engine's [`Fs`]. Figures a platform does not report stay zero.
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use thoth_engine::fs::{Fs, FsError, FsFile};

/// Thread groups, in column order; a thread belongs to the first whose prefix its name starts
/// with. Prefixes fit Linux's 15-byte thread names.
const PREFIXES: [(&str, &str); 11] = [
    ("log", "thoth-log-"),
    ("seal", "thoth-seal-"),
    ("compaction", "thoth-compactio"),
    ("visibility", "thoth-visibilit"),
    ("derived", "thoth-derived"),
    ("fjall", "fjall:"),
    ("writer", "soak-writer"),
    ("reader", "soak-reader"),
    ("searcher", "soak-searcher"),
    ("trainer", "soak-trainer"),
    ("other", ""),
];

pub const GROUPS: [&str; PREFIXES.len()] = {
    let mut g = [""; PREFIXES.len()];
    let mut i = 0;
    while i < g.len() {
        g[i] = PREFIXES[i].0;
        i += 1;
    }
    g
};

/// File kinds, in column order: Packs, the active and sealing logs, Projections (field and
/// vector), Rowsets, index files (text, filter, IVF lists), the text and IVF builds' spill
/// runs, and everything else.
pub const KINDS: [&str; 11] = [
    "pack",
    "log",
    "projection",
    "vector_projection",
    "rowset",
    "text_index",
    "filter_index",
    "ivf_lists",
    "text_spill",
    "ivf_spill",
    "other",
];

/// Index in [`KINDS`] of the file at `path`, staged (`.tmp`) or in place, by its name.
pub fn kind_of(path: &Path) -> usize {
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    let kind = if name.ends_with("-ivf-spill.tmp") {
        "ivf_spill"
    } else if name.ends_with("-spill.tmp") {
        "text_spill"
    } else {
        let name = name.strip_suffix(".tmp").unwrap_or(name);
        match name.rsplit_once(['.', '-']).map_or("", |(_, ext)| ext) {
            "pack" => "pack",
            "log" => "log",
            "col" => "projection",
            "vec" => "vector_projection",
            "map" => "rowset",
            "bm25" => "text_index",
            "eq" | "num" => "filter_index",
            "lists" => "ivf_lists",
            _ => "other",
        }
    };
    KINDS.iter().position(|k| *k == kind).expect("a kind")
}

/// Index in [`GROUPS`] of a thread named `name`. The engine's rerank readers count as
/// searchers: they read only for searches.
pub fn group_of(name: &str) -> usize {
    let name = if name.starts_with("thoth-rerank") {
        "soak-searcher"
    } else {
        name
    };
    PREFIXES
        .iter()
        .position(|(_, p)| name.starts_with(p))
        .expect("the last prefix matches every name")
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Usage {
    /// User and system CPU seconds of the process since it started.
    pub cpu_seconds: f64,
    /// User and system CPU seconds of each group's threads, in [`GROUPS`] order, those that
    /// exited included (see [`reconcile`]).
    pub group_cpu_seconds: [f64; GROUPS.len()],
    /// Bytes the process read from and wrote to storage devices, page-cache hits excluded.
    pub disk_read_bytes: u64,
    pub disk_written_bytes: u64,
    /// Bytes the process allocated and has not freed ([`CountingAlloc`]), zeroed allocations
    /// whose pages were never touched included: it can exceed resident memory.
    pub heap_in_use_bytes: u64,
}

/// The system allocator, counting the bytes allocated and not yet freed, so a tick reads the
/// heap in use without the allocator's statistics: glibc's `mallinfo2` walks every free chunk
/// holding each arena's lock, ~140 ms a tick on plexsrv with a 12 GiB block cache, and the
/// threads blocked on an arena meanwhile held the block cache's lock: every second, every
/// search stalled for 25-80 ms (thoth-ng-ybri). Requested sizes, not the allocator's chunks.
pub struct CountingAlloc {
    slots: [Slot; SLOTS],
}

/// Per-thread-ish counters, so threads do not contend on one cache line.
const SLOTS: usize = 64;

#[repr(align(128))]
struct Slot(std::sync::atomic::AtomicI64);

#[global_allocator]
static HEAP: CountingAlloc = CountingAlloc {
    slots: [const { Slot(std::sync::atomic::AtomicI64::new(0)) }; SLOTS],
};

impl CountingAlloc {
    /// Bytes allocated and not freed, by every thread.
    pub fn in_use(&self) -> u64 {
        let sum: i64 = (self.slots.iter())
            .map(|s| s.0.load(Ordering::Relaxed))
            .sum();
        sum.max(0) as u64
    }

    fn add(&self, bytes: isize) {
        thread_local!(static KEY: u8 = const { 0 });
        // A const thread-local without Drop never allocates and outlives the thread's other
        // allocations; its address spreads the threads over the slots.
        let at = KEY.with(|k| k as *const u8 as usize);
        let slot = ((at >> 6).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 58) % SLOTS;
        self.slots[slot]
            .0
            .fetch_add(bytes as i64, Ordering::Relaxed);
    }
}

// SAFETY: every call goes to the system allocator unchanged; the counters only add up sizes.
unsafe impl std::alloc::GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
        let p = unsafe { std::alloc::System.alloc(layout) };
        if !p.is_null() {
            self.add(layout.size() as isize);
        }
        p
    }
    unsafe fn alloc_zeroed(&self, layout: std::alloc::Layout) -> *mut u8 {
        let p = unsafe { std::alloc::System.alloc_zeroed(layout) };
        if !p.is_null() {
            self.add(layout.size() as isize);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, layout: std::alloc::Layout) {
        unsafe { std::alloc::System.dealloc(p, layout) };
        self.add(-(layout.size() as isize));
    }
    unsafe fn realloc(&self, p: *mut u8, layout: std::alloc::Layout, size: usize) -> *mut u8 {
        let q = unsafe { std::alloc::System.realloc(p, layout, size) };
        if !q.is_null() {
            self.add(size as isize - layout.size() as isize);
        }
        q
    }
}

pub fn usage() -> Usage {
    let mut u = Usage::default();
    #[cfg(unix)]
    {
        // SAFETY: getrusage fills the zeroed C struct it is given.
        let mut r: libc::rusage = unsafe { std::mem::zeroed() };
        if unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut r) } == 0 {
            let secs = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 * 1e-6;
            u.cpu_seconds = secs(r.ru_utime) + secs(r.ru_stime);
        }
    }
    u.heap_in_use_bytes = HEAP.in_use();
    let mut threads = Vec::new();
    sample(&mut u, &mut threads);
    reconcile(&mut u, &threads);
    u
}

/// Threads seen alive, as `(id, group, CPU seconds)`, and CPU credited to the groups of threads
/// that have since exited.
#[derive(Default)]
struct Exited {
    seen: std::collections::HashMap<u64, (usize, f64)>,
    carry: [f64; GROUPS.len()],
}

static EXITED: std::sync::Mutex<Option<Exited>> = std::sync::Mutex::new(None);

/// Keeps the CPU of exited threads in their groups (5gu): a thread that is gone takes its time
/// out of the live sums, and derived build threads live only one build. What a thread used up
/// to its last sighting stays with its group; the process total not covered by the live threads
/// and what is already credited went to the threads that exited since the last call, split
/// evenly among them. shortcut: a thread born and gone between two calls is never seen, its time
/// stays unattributed (the groups sum to under `cpu_seconds`); sample faster if it matters.
fn reconcile(u: &mut Usage, threads: &[(u64, usize, f64)]) {
    let mut guard = EXITED.lock().unwrap_or_else(|e| e.into_inner());
    let st = guard.get_or_insert_with(Exited::default);
    let gone: Vec<(usize, f64)> = (st.seen.iter())
        .filter(|(id, _)| !threads.iter().any(|t| t.0 == **id))
        .map(|(_, v)| *v)
        .collect();
    st.seen = threads.iter().map(|&(id, g, c)| (id, (g, c))).collect();
    for &(g, c) in &gone {
        st.carry[g] += c;
    }
    let live_and_credited = u.group_cpu_seconds.iter().sum::<f64>() + st.carry.iter().sum::<f64>();
    if !gone.is_empty() {
        let share = (u.cpu_seconds - live_and_credited).max(0.0) / gone.len() as f64;
        for &(g, _) in &gone {
            st.carry[g] += share;
        }
    }
    for (g, c) in st.carry.iter().enumerate() {
        u.group_cpu_seconds[g] += c;
    }
}

#[cfg(target_os = "macos")]
fn sample(u: &mut Usage, threads: &mut Vec<(u64, usize, f64)>) {
    use libc::{c_int, proc_pidinfo, proc_threadinfo, PROC_PIDTHREADINFO};
    const PROC_PIDLISTTHREADS: c_int = 6;
    let pid = std::process::id() as c_int;
    let mut ids = vec![0u64; 4096];
    // SAFETY: proc_pidinfo writes at most the given byte size into the buffer.
    let n = unsafe {
        proc_pidinfo(
            pid,
            PROC_PIDLISTTHREADS,
            0,
            ids.as_mut_ptr().cast(),
            (ids.len() * 8) as c_int,
        )
    };
    let size = std::mem::size_of::<proc_threadinfo>() as c_int;
    for &id in &ids[..n.max(0) as usize / 8] {
        // SAFETY: as above, into one zeroed C struct of that size.
        let mut t: proc_threadinfo = unsafe { std::mem::zeroed() };
        let got = unsafe {
            proc_pidinfo(
                pid,
                PROC_PIDTHREADINFO,
                id,
                (&mut t as *mut proc_threadinfo).cast(),
                size,
            )
        };
        if got == size {
            let name: Vec<u8> = t
                .pth_name
                .iter()
                .take_while(|&&c| c != 0)
                .map(|&c| c as u8)
                .collect();
            let group = group_of(std::str::from_utf8(&name).unwrap_or(""));
            // Nanoseconds, unlike rusage_info's Mach ticks.
            let secs = (t.pth_user_time + t.pth_system_time) as f64 * 1e-9;
            u.group_cpu_seconds[group] += secs;
            threads.push((id, group, secs));
        }
    }
    // SAFETY: flavor RUSAGE_INFO_V2 writes one rusage_info_v2.
    let mut ri: libc::rusage_info_v2 = unsafe { std::mem::zeroed() };
    let ok = unsafe {
        libc::proc_pid_rusage(
            pid,
            libc::RUSAGE_INFO_V2,
            (&mut ri as *mut libc::rusage_info_v2).cast(),
        )
    };
    if ok == 0 {
        u.disk_read_bytes = ri.ri_diskio_bytesread;
        u.disk_written_bytes = ri.ri_diskio_byteswritten;
    }
}

#[cfg(target_os = "linux")]
fn sample(u: &mut Usage, threads: &mut Vec<(u64, usize, f64)>) {
    // SAFETY: sysconf only reads a constant.
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) }.max(1) as f64;
    for task in std::fs::read_dir("/proc/self/task")
        .into_iter()
        .flatten()
        .flatten()
    {
        let Ok(stat) = std::fs::read_to_string(task.path().join("stat")) else {
            continue;
        };
        // `tid (comm) state ...`: comm may hold spaces and parentheses, so cut at the last ')'.
        let (Some(open), Some(close)) = (stat.find('('), stat.rfind(')')) else {
            continue;
        };
        // utime and stime are fields 14 and 15; the first after the comm is field 3.
        let ticks: u64 = stat[close + 1..]
            .split_whitespace()
            .skip(11)
            .take(2)
            .filter_map(|v| v.parse::<u64>().ok())
            .sum();
        // Those come in clock ticks (10 ms), too coarse for a thread's share of a short tick;
        // schedstat's first field is its run time in ns, 0 where the kernel keeps no sched info.
        let ns = std::fs::read_to_string(task.path().join("schedstat"))
            .ok()
            .and_then(|s| s.split_whitespace().next()?.parse::<u64>().ok())
            .filter(|&ns| ns > 0);
        let group = group_of(&stat[open + 1..close]);
        let secs = ns.map_or(ticks as f64 / hz, |ns| ns as f64 * 1e-9);
        u.group_cpu_seconds[group] += secs;
        let tid = task.file_name().to_str().and_then(|t| t.parse().ok());
        threads.extend(tid.map(|tid| (tid, group, secs)));
    }
    for line in std::fs::read_to_string("/proc/self/io")
        .unwrap_or_default()
        .lines()
    {
        let value = |v: &str| v.trim().parse().unwrap_or(0);
        if let Some(v) = line.strip_prefix("read_bytes:") {
            u.disk_read_bytes = value(v);
        } else if let Some(v) = line.strip_prefix("write_bytes:") {
            u.disk_written_bytes = value(v);
        }
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn sample(_: &mut Usage, _: &mut Vec<(u64, usize, f64)>) {}

/// The host's CPU clock and thermal throttling (nmx5: a laptop that clamps every core to its
/// lowest clock for ~40 s at a time, which reads as a latency regression), and the process's
/// open file descriptors. `None` where the platform does not report a figure.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Host {
    /// Mean and lowest current clock over the online CPUs, in MHz.
    pub cpu_mhz: Option<(f64, f64)>,
    /// Every online CPU's `core_throttle_count` plus `package_throttle_count`, so far. A
    /// package's count repeats in each of its CPUs, and a core's in each of its siblings: an
    /// index that grows while throttled, not an event count.
    pub throttle_count: Option<u64>,
    pub open_fds: Option<u64>,
}

pub fn host() -> Host {
    let (cpu_mhz, throttle_count) = cpu_at(Path::new("/"));
    Host {
        cpu_mhz,
        throttle_count,
        open_fds: open_fds(),
    }
}

/// The clock and throttle count under `root`'s `sys/devices/system/cpu`, the clock from
/// `proc/cpuinfo` if no CPU has cpufreq: Linux's layout; neither exists elsewhere.
fn cpu_at(root: &Path) -> (Option<(f64, f64)>, Option<u64>) {
    let read = |p: &Path| std::fs::read_to_string(p).ok();
    let num = |p: &Path| read(p)?.trim().parse::<u64>().ok();
    let mut mhz = Vec::new();
    let mut throttle = None;
    let cpus = std::fs::read_dir(root.join("sys/devices/system/cpu"));
    for cpu in cpus.into_iter().flatten().flatten() {
        let name = cpu.file_name();
        let id = name.to_str().and_then(|n| n.strip_prefix("cpu"));
        let path = cpu.path();
        // cpu0 often has no `online` file: it cannot go offline.
        if !id.is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
            || num(&path.join("online")) == Some(0)
        {
            continue;
        }
        mhz.extend(num(&path.join("cpufreq/scaling_cur_freq")).map(|khz| khz as f64 / 1000.0));
        for f in ["core_throttle_count", "package_throttle_count"] {
            if let Some(n) = num(&path.join("thermal_throttle").join(f)) {
                *throttle.get_or_insert(0) += n;
            }
        }
    }
    if mhz.is_empty() {
        let cpuinfo = read(&root.join("proc/cpuinfo")).unwrap_or_default();
        mhz = (cpuinfo.lines())
            .filter_map(|l| {
                l.strip_prefix("cpu MHz")?
                    .split_once(':')?
                    .1
                    .trim()
                    .parse()
                    .ok()
            })
            .collect();
    }
    let clock = (!mhz.is_empty()).then(|| {
        let mean = mhz.iter().sum::<f64>() / mhz.len() as f64;
        (mean, mhz.iter().copied().fold(f64::INFINITY, f64::min))
    });
    (clock, throttle)
}

fn open_fds() -> Option<u64> {
    let dir = if cfg!(target_os = "linux") {
        "/proc/self/fd"
    } else if cfg!(target_os = "macos") {
        "/dev/fd"
    } else {
        return None;
    };
    // Less the descriptor the listing holds on the directory itself.
    Some((std::fs::read_dir(dir).ok()?.count() as u64).saturating_sub(1))
}

/// Bytes read and appended, and syncs (file and directory), through a [`CountingFs`], per
/// thread group in [`GROUPS`] order, and the derived group's bytes per file kind in [`KINDS`]
/// order. Logical bytes: page-cache hits count, and fjall's PK directory, which does its own
/// I/O, does not.
#[derive(Default)]
pub struct FsIo {
    read: [AtomicU64; GROUPS.len()],
    written: [AtomicU64; GROUPS.len()],
    syncs: [AtomicU64; GROUPS.len()],
    derived_read: [AtomicU64; KINDS.len()],
    derived_written: [AtomicU64; KINDS.len()],
    /// `Fs::open`s of `.pack` and `.dir` files: misses of the `pack.max_open_packs` handle LRU,
    /// plus the opens of seals' and compactions' readers.
    pack_opens: AtomicU64,
}

thread_local! {
    static GROUP: usize = group_of(std::thread::current().name().unwrap_or(""));
}

/// Index of the derived group in [`GROUPS`].
const DERIVED: usize = 4;

impl FsIo {
    pub fn derived_read_bytes(&self) -> [u64; KINDS.len()] {
        self.derived_read
            .each_ref()
            .map(|c| c.load(Ordering::Relaxed))
    }

    pub fn derived_written_bytes(&self) -> [u64; KINDS.len()] {
        self.derived_written
            .each_ref()
            .map(|c| c.load(Ordering::Relaxed))
    }

    pub fn read_bytes(&self) -> [u64; GROUPS.len()] {
        self.read.each_ref().map(|c| c.load(Ordering::Relaxed))
    }

    pub fn written_bytes(&self) -> [u64; GROUPS.len()] {
        self.written.each_ref().map(|c| c.load(Ordering::Relaxed))
    }

    pub fn syncs(&self) -> [u64; GROUPS.len()] {
        self.syncs.each_ref().map(|c| c.load(Ordering::Relaxed))
    }

    pub fn pack_opens(&self) -> u64 {
        self.pack_opens.load(Ordering::Relaxed)
    }

    fn add(counters: &[AtomicU64; GROUPS.len()], n: usize) {
        // Relaxed: each counter is read on its own, like a metrics counter.
        GROUP.with(|g| counters[*g].fetch_add(n as u64, Ordering::Relaxed));
    }

    /// Charges `n` bytes of a file of kind `kind` to the derived group's, if the caller's.
    fn add_kind(counters: &[AtomicU64; KINDS.len()], kind: usize, n: usize) {
        if GROUP.with(|g| *g == DERIVED) {
            counters[kind].fetch_add(n as u64, Ordering::Relaxed);
        }
    }
}

/// An [`Fs`] that charges every read and append to the calling thread's group.
pub struct CountingFs {
    inner: Arc<dyn Fs>,
    io: Arc<FsIo>,
}

impl CountingFs {
    pub fn new(inner: Arc<dyn Fs>) -> Self {
        Self {
            inner,
            io: Arc::default(),
        }
    }

    pub fn io(&self) -> Arc<FsIo> {
        Arc::clone(&self.io)
    }

    fn wrap(&self, file: Box<dyn FsFile>, path: &Path) -> Box<dyn FsFile> {
        Box::new(CountingFile {
            inner: file,
            io: self.io(),
            kind: kind_of(path),
        })
    }
}

impl Fs for CountingFs {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(self.wrap(self.inner.create(path)?, path))
    }
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        if matches!(
            path.extension().and_then(|e| e.to_str()),
            Some("pack" | "dir")
        ) {
            self.io.pack_opens.fetch_add(1, Ordering::Relaxed);
        }
        Ok(self.wrap(self.inner.open(path)?, path))
    }
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(self.wrap(self.inner.open_append(path)?, path))
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        self.inner.rename(from, to)
    }
    fn remove(&self, path: &Path) -> Result<(), FsError> {
        self.inner.remove(path)
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        self.inner.list(dir)
    }
    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        self.inner.create_dir_all(path)
    }
    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        FsIo::add(&self.io.syncs, 1);
        self.inner.sync_dir(dir)
    }
    fn crash_point(&self, name: &str) -> Result<(), FsError> {
        self.inner.crash_point(name)
    }
}

struct CountingFile {
    inner: Box<dyn FsFile>,
    io: Arc<FsIo>,
    /// Index in [`KINDS`].
    kind: usize,
}

impl FsFile for CountingFile {
    fn len(&self) -> u64 {
        self.inner.len()
    }
    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        self.inner.append(buf)?;
        FsIo::add(&self.io.written, buf.len());
        FsIo::add_kind(&self.io.derived_written, self.kind, buf.len());
        Ok(())
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        self.inner.read_at(offset, buf)?;
        FsIo::add(&self.io.read, buf.len());
        FsIo::add_kind(&self.io.derived_read, self.kind, buf.len());
        Ok(())
    }
    fn will_need(&self, offset: u64, len: u64) {
        self.inner.will_need(offset, len)
    }
    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        self.inner.set_len(len)
    }
    fn sync_data(&self) -> Result<(), FsError> {
        FsIo::add(&self.io.syncs, 1);
        self.inner.sync_data()
    }
    fn sync_all(&self) -> Result<(), FsError> {
        FsIo::add(&self.io.syncs, 1);
        self.inner.sync_all()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_clock_and_throttle_count_are_read_from_sysfs_else_cpuinfo() {
        let root = tempfile::tempdir().unwrap();
        let write = |p: &str, v: &str| {
            let p = root.path().join(p);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, v).unwrap();
        };
        assert_eq!(cpu_at(root.path()), (None, None), "neither exists");
        write(
            "proc/cpuinfo",
            "processor\t: 0\ncpu MHz\t\t: 800.000\nprocessor\t: 1\ncpu MHz\t\t: 3200.5\n",
        );
        assert_eq!(cpu_at(root.path()), (Some((2000.25, 800.0)), None));
        let cpu = |p: &str, v: &str| write(&format!("sys/devices/system/cpu/{p}"), v);
        cpu("cpu0/cpufreq/scaling_cur_freq", "800000\n");
        cpu("cpu0/thermal_throttle/core_throttle_count", "5\n");
        cpu("cpu0/thermal_throttle/package_throttle_count", "100\n");
        cpu("cpu1/online", "1\n");
        cpu("cpu1/cpufreq/scaling_cur_freq", "3000000\n");
        cpu("cpu1/thermal_throttle/core_throttle_count", "7\n");
        // Offline, and not a CPU.
        cpu("cpu2/online", "0\n");
        cpu("cpu2/cpufreq/scaling_cur_freq", "100000\n");
        cpu("cpufreq/scaling_cur_freq", "100000\n");
        assert_eq!(cpu_at(root.path()), (Some((1900.0, 800.0)), Some(112)));
    }

    #[test]
    fn files_are_classified_by_their_names() {
        assert_eq!(GROUPS[DERIVED], "derived");
        let kind = |p: &str| KINDS[kind_of(Path::new(p))];
        for (path, want) in [
            ("d/segments/doc-000012.pack", "pack"),
            ("d/active.log", "log"),
            (
                "d/derived/projections/f00001-01-09-g000004.col.tmp",
                "projection",
            ),
            ("d/derived/vectors/v00003-01-09.vec", "vector_projection"),
            ("d/derived/rowsets/rowset-000004.map.tmp", "rowset"),
            ("d/indexes/d1-s000004-bm25.tmp", "text_index"),
            ("d/indexes/d2-s000004-eq", "filter_index"),
            ("d/indexes/d3-s000004-ivf-v000001.lists", "ivf_lists"),
            ("d/indexes/d1-s000004-spill.tmp", "text_spill"),
            ("d/indexes/d3-s000004-ivf-spill.tmp", "ivf_spill"),
            ("d/manifest-000001", "other"),
        ] {
            assert_eq!(kind(path), want, "{path}");
        }
    }
}
