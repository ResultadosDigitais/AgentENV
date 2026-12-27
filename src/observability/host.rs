use std::cmp;
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::{Context, Result};
use nix::sys::statvfs::statvfs;
use tracing::warn;

const FIRST_REQUEST_CPU_SAMPLE_WINDOW: Duration = Duration::from_millis(100);
const CGROUP_ROOT: &str = "/sys/fs/cgroup";
const PROC_SELF_CGROUP: &str = "/proc/self/cgroup";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiskMetric {
    pub mount_point: String,
    pub device: String,
    pub filesystem_type: String,
    pub used_bytes: u64,
    pub total_bytes: u64,
}

/// Latest sampled host resource snapshot used in node observability responses.
#[derive(Clone, Debug, Default)]
pub struct HostMetrics {
    pub cpu_percent: u32,
    pub cpu_count: u32,
    pub memory_used_bytes: u64,
    /// Working set of the runtime cgroup: memory.current minus inactive_file,
    /// the figure kubelet reports. `None` when memory.stat cannot be read or
    /// the node has no cgroup memory limit; never zero for "unknown".
    pub memory_working_set_bytes: Option<u64>,
    /// Memory the runtime cgroup cannot give back: memory.current minus the
    /// active and inactive page cache, the figure MemAvailable reports for the
    /// cgroup. `None` when memory.current or either file figure cannot be
    /// read, or when there is no cgroup memory limit; never zero for
    /// "unknown". See `parse_memory_stat_active_file`.
    pub memory_unreclaimable_bytes: Option<u64>,
    pub memory_total_bytes: u64,
    pub disks: Vec<DiskMetric>,
}

/// Request-time collector for host CPU, memory, and disk metrics.
///
/// Each call reads current host state and returns a fresh snapshot.
///
/// CPU utilization uses two samples; on the first call the collector waits
/// `FIRST_REQUEST_CPU_SAMPLE_WINDOW` between samples so it can return a
/// measured value immediately.
#[derive(Clone)]
pub struct HostMetricsCollector {
    previous_cpu: Arc<RwLock<Option<CpuSample>>>,
    cgroup_files: Arc<CgroupFilePaths>,
}

#[derive(Clone, Copy, Debug)]
struct CpuSample {
    total: u64,
    idle: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CgroupMemoryLimit {
    limit_bytes: u64,
    used_bytes: Option<u64>,
    active_file_bytes: Option<u64>,
    inactive_file_bytes: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct MemoryReading {
    total_bytes: u64,
    used_bytes: u64,
    working_set_bytes: Option<u64>,
    unreclaimable_bytes: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct CgroupFilePaths {
    cpu_max: Vec<PathBuf>,
    memory_max: Vec<PathBuf>,
    memory_current: Vec<PathBuf>,
    memory_stat: Vec<PathBuf>,
}

impl HostMetricsCollector {
    pub fn new() -> Self {
        Self {
            previous_cpu: Arc::new(RwLock::new(None)),
            cgroup_files: Arc::new(CgroupFilePaths::detect()),
        }
    }

    pub fn collect(&self) -> HostMetrics {
        match self.collect_host_metrics() {
            Ok(snapshot) => snapshot,
            Err(err) => {
                warn!(error = %err, "failed to collect host metrics");
                self.reset_cpu_baseline();
                HostMetrics::default()
            }
        }
    }

    fn reset_cpu_baseline(&self) {
        if let Ok(mut guard) = self.previous_cpu.write() {
            *guard = Self::read_cpu_sample().ok();
        }
    }

    fn collect_host_metrics(&self) -> Result<HostMetrics> {
        let previous_cpu = self.previous_cpu.read().ok().and_then(|guard| *guard);
        let (baseline_cpu, current_cpu) = if let Some(previous) = previous_cpu {
            (previous, Self::read_cpu_sample()?)
        } else {
            // On the first request, take two short-window samples so CPU usage
            // is computed immediately instead of returning a synthetic zero.
            let first = Self::read_cpu_sample()?;
            std::thread::sleep(FIRST_REQUEST_CPU_SAMPLE_WINDOW);
            let second = Self::read_cpu_sample()?;
            (first, second)
        };
        let cpu_percent = cpu_percent_between(baseline_cpu, current_cpu);

        if let Ok(mut guard) = self.previous_cpu.write() {
            *guard = Some(current_cpu);
        }

        let host_cpu_count = std::thread::available_parallelism()
            .map(|parallelism| parallelism.get() as u32)
            .unwrap_or(1);
        let cpu_count = self
            .read_cgroup_cpu_limit_count()
            .map(|limit| limit.min(host_cpu_count).max(1))
            .unwrap_or(host_cpu_count);

        let (host_memory_total_bytes, host_memory_used_bytes) = Self::read_memory_bytes()?;
        let memory = self.read_memory(host_memory_total_bytes, host_memory_used_bytes);

        Ok(HostMetrics {
            cpu_percent,
            cpu_count,
            memory_used_bytes: memory.used_bytes,
            memory_working_set_bytes: memory.working_set_bytes,
            memory_unreclaimable_bytes: memory.unreclaimable_bytes,
            memory_total_bytes: memory.total_bytes,
            disks: Self::read_disk_metrics()?,
        })
    }

    /// Resolves the memory figures against the runtime cgroup limit when one
    /// applies, otherwise against the host totals. The raw used figure is
    /// memory.current; the working set subtracts inactive_file from it and is
    /// only published when both memory.current and memory.stat are readable.
    /// The unreclaimable figure subtracts BOTH file caches from memory.current
    /// and is only published when all three are readable; it is clamped by the
    /// cgroup limit. MemTotal - MemAvailable is not used here: it would mix
    /// the host numerator (measured on xjrbh as 4.4 GB of 131.9 GB) with the
    /// cgroup limit published as memory_total_bytes (115324 MiB).
    fn read_memory(&self, host_total_bytes: u64, host_used_bytes: u64) -> MemoryReading {
        self.read_cgroup_memory_limit()
            .filter(|limit| limit.limit_bytes <= host_total_bytes)
            .map(|limit| MemoryReading {
                total_bytes: limit.limit_bytes,
                used_bytes: limit
                    .used_bytes
                    .unwrap_or(host_used_bytes)
                    .min(limit.limit_bytes),
                working_set_bytes: limit.used_bytes.zip(limit.inactive_file_bytes).map(
                    |(current, inactive_file)| {
                        current.saturating_sub(inactive_file).min(limit.limit_bytes)
                    },
                ),
                unreclaimable_bytes: limit
                    .used_bytes
                    .zip(limit.active_file_bytes)
                    .zip(limit.inactive_file_bytes)
                    .map(|((current, active_file), inactive_file)| {
                        current
                            .saturating_sub(active_file)
                            .saturating_sub(inactive_file)
                            .min(limit.limit_bytes)
                    }),
            })
            .unwrap_or(MemoryReading {
                total_bytes: host_total_bytes,
                used_bytes: host_used_bytes,
                working_set_bytes: None,
                unreclaimable_bytes: None,
            })
    }

    fn read_cpu_sample() -> Result<CpuSample> {
        let content = fs::read_to_string("/proc/stat").context("read /proc/stat")?;
        let line = content
            .lines()
            .find(|line| line.starts_with("cpu "))
            .context("missing aggregate cpu line in /proc/stat")?;

        let values = line
            .split_whitespace()
            .skip(1)
            .map(|raw| raw.parse::<u64>())
            .collect::<std::result::Result<Vec<_>, _>>()
            .context("parse CPU counters from /proc/stat")?;

        let idle = values.get(3).copied().unwrap_or(0) + values.get(4).copied().unwrap_or(0);
        Ok(CpuSample {
            total: values.into_iter().sum(),
            idle,
        })
    }

    fn read_memory_bytes() -> Result<(u64, u64)> {
        let content = fs::read_to_string("/proc/meminfo").context("read /proc/meminfo")?;
        let mut total_kib = None;
        let mut available_kib = None;

        for line in content.lines() {
            if let Some((key, value)) = line.split_once(':') {
                let kib = value
                    .split_whitespace()
                    .next()
                    .context("missing meminfo numeric value")?
                    .parse::<u64>()
                    .with_context(|| format!("parse meminfo value for key {}", key))?;
                match key {
                    "MemTotal" => total_kib = Some(kib),
                    "MemAvailable" => available_kib = Some(kib),
                    _ => {}
                }
            }
        }

        let total = total_kib.context("MemTotal missing in /proc/meminfo")? * 1024;
        let available = available_kib.context("MemAvailable missing in /proc/meminfo")? * 1024;

        Ok((total, total.saturating_sub(available)))
    }

    fn read_cgroup_cpu_limit_count(&self) -> Option<u32> {
        self.cgroup_files
            .read_first(&self.cgroup_files.cpu_max)
            .as_deref()
            .and_then(Self::parse_cgroup_v2_cpu_limit)
    }

    fn parse_cgroup_v2_cpu_limit(content: &str) -> Option<u32> {
        let mut fields = content.split_whitespace();
        let quota = fields.next()?;
        if quota == "max" {
            return None;
        }
        let quota = quota.parse::<u64>().ok()?;
        let period = fields.next()?.parse::<u64>().ok()?;
        Self::cpu_quota_to_count(quota, period)
    }

    fn cpu_quota_to_count(quota: u64, period: u64) -> Option<u32> {
        if quota == 0 || period == 0 {
            return None;
        }

        // Heartbeat currently exposes CPU capacity as an integer.  Use the
        // whole-CPU part of a cgroup quota, while still reporting at least one
        // CPU for valid sub-CPU limits such as Kubernetes `500m`.
        Some(cmp::max(quota / period, 1).min(u32::MAX as u64) as u32)
    }

    fn read_cgroup_memory_limit(&self) -> Option<CgroupMemoryLimit> {
        self.cgroup_files
            .read_first(&self.cgroup_files.memory_max)
            .as_deref()
            .and_then(|limit| {
                // Read memory.stat once: the working set and the unreclaimable
                // figure are two readings of the same file.
                let memory_stat = self.cgroup_files.read_first(&self.cgroup_files.memory_stat);
                Self::parse_cgroup_memory_limit(limit).map(|limit_bytes| CgroupMemoryLimit {
                    limit_bytes,
                    used_bytes: self
                        .cgroup_files
                        .read_first(&self.cgroup_files.memory_current)
                        .as_deref()
                        .and_then(Self::parse_cgroup_memory_usage),
                    inactive_file_bytes: memory_stat
                        .as_deref()
                        .and_then(Self::parse_memory_stat_inactive_file),
                    active_file_bytes: memory_stat
                        .as_deref()
                        .and_then(Self::parse_memory_stat_active_file),
                })
            })
    }

    /// Reads the reclaimable inactive page cache from a cgroup memory.stat.
    /// cgroup v1 reports the hierarchical figure as `total_inactive_file`,
    /// which kubelet prefers; cgroup v2 reports `inactive_file`.
    fn parse_memory_stat_inactive_file(content: &str) -> Option<u64> {
        let value_of = |wanted: &str| {
            content.lines().find_map(|line| {
                let (key, value) = line.split_once(' ')?;
                (key == wanted).then(|| value.trim().parse::<u64>().ok())?
            })
        };
        value_of("total_inactive_file").or_else(|| value_of("inactive_file"))
    }

    /// Reads the active page cache from a cgroup memory.stat: file pages the
    /// kernel keeps mapped or recently used. Together with inactive_file it is
    /// what the unreclaimable figure subtracts from memory.current, because
    /// only the resident and kernel memory is memory the container cannot give
    /// back. cgroup v1 reports the hierarchical figure as `total_active_file`,
    /// which wins per component like total_inactive_file for the working set;
    /// cgroup v2 reports `active_file`.
    ///
    /// MemTotal - MemAvailable is deliberately NOT the definition: the
    /// published total (memory_total_bytes) is the cgroup limit of 115324 MiB,
    /// so subtracting a host figure would mix scales. Measured on the empty
    /// node xjrbh on 2026-12-07 (OPSAI-10061): the cgroup held 50% raw, the
    /// working set reported 4% and the old summed formula 48%, while only
    /// ~3.5% was unreclaimable — which is what current - active_file -
    /// inactive_file reports.
    fn parse_memory_stat_active_file(content: &str) -> Option<u64> {
        let value_of = |wanted: &str| {
            content.lines().find_map(|line| {
                let (key, value) = line.split_once(' ')?;
                (key == wanted).then(|| value.trim().parse::<u64>().ok())?
            })
        };
        value_of("total_active_file").or_else(|| value_of("active_file"))
    }

    fn parse_cgroup_memory_limit(content: &str) -> Option<u64> {
        let value = content.trim();
        if value == "max" {
            return None;
        }
        value.parse::<u64>().ok().filter(|limit| *limit > 0)
    }

    fn parse_cgroup_memory_usage(content: &str) -> Option<u64> {
        content.trim().parse::<u64>().ok()
    }

    fn read_disk_metrics() -> Result<Vec<DiskMetric>> {
        let mounts = parse_mounts(
            &fs::read_to_string("/proc/self/mounts").context("read /proc/self/mounts")?,
        );
        let mut seen_mount_points = HashSet::new();
        let mut disks = Vec::new();

        for mount in mounts {
            if !seen_mount_points.insert(mount.mount_point.clone()) {
                continue;
            }
            if !Self::is_real_mount(&mount) {
                continue;
            }

            let Ok(stats) = statvfs(Path::new(&mount.mount_point)) else {
                continue;
            };

            let block_size = stats.fragment_size();
            let total_bytes = stats.blocks().saturating_mul(block_size);
            let free_bytes = stats.blocks_free().saturating_mul(block_size);
            disks.push(DiskMetric {
                mount_point: mount.mount_point,
                device: mount.device,
                filesystem_type: mount.filesystem_type,
                used_bytes: total_bytes.saturating_sub(free_bytes),
                total_bytes,
            });
        }

        Ok(disks)
    }

    fn is_real_mount(mount: &MountEntry) -> bool {
        matches!(
            mount.filesystem_type.as_str(),
            "ext2" | "ext3" | "ext4" | "xfs" | "btrfs" | "overlay" | "tmpfs"
        ) && (mount.device.starts_with('/') || mount.filesystem_type == "tmpfs")
    }
}

impl Default for HostMetricsCollector {
    fn default() -> Self {
        Self::new()
    }
}

impl CgroupFilePaths {
    fn detect() -> Self {
        Self::from_proc_self_cgroup(
            &fs::read_to_string(PROC_SELF_CGROUP).unwrap_or_default(),
            CGROUP_ROOT,
        )
    }

    fn from_proc_self_cgroup(content: &str, cgroup_root: impl AsRef<Path>) -> Self {
        Self {
            cpu_max: cgroup_file_candidates(content, cgroup_root.as_ref(), "cpu.max"),
            memory_max: cgroup_file_candidates(content, cgroup_root.as_ref(), "memory.max"),
            memory_current: cgroup_file_candidates(content, cgroup_root.as_ref(), "memory.current"),
            memory_stat: cgroup_file_candidates(content, cgroup_root.as_ref(), "memory.stat"),
        }
    }

    fn read_first(&self, paths: &[PathBuf]) -> Option<String> {
        paths.iter().find_map(|path| fs::read_to_string(path).ok())
    }
}

fn cgroup_file_candidates(
    proc_self_cgroup: &str,
    cgroup_root: &Path,
    file_name: &str,
) -> Vec<PathBuf> {
    let mut candidates = Vec::new();
    for line in proc_self_cgroup.lines() {
        let mut fields = line.splitn(3, ':');
        let _hierarchy_id = fields.next();
        let controllers = fields.next().unwrap_or_default();
        let cgroup_path = fields.next().unwrap_or_default();

        if controllers.is_empty() {
            candidates.push(cgroup_path_join(cgroup_root, cgroup_path, file_name));
        }
    }

    candidates
}

fn cgroup_path_join(base: &Path, cgroup_path: &str, file_name: &str) -> PathBuf {
    let relative = cgroup_path.trim_start_matches('/');
    if relative.is_empty() {
        base.join(file_name)
    } else {
        base.join(relative).join(file_name)
    }
}

fn cpu_percent_between(previous: CpuSample, current: CpuSample) -> u32 {
    let delta_total = current.total.saturating_sub(previous.total);
    if delta_total == 0 {
        return 0;
    }

    let delta_idle = current.idle.saturating_sub(previous.idle);
    let busy = delta_total.saturating_sub(delta_idle);
    ((busy as f64 / delta_total as f64) * 100.0).trunc() as u32
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct MountEntry {
    device: String,
    mount_point: String,
    filesystem_type: String,
}

fn parse_mounts(content: &str) -> Vec<MountEntry> {
    content
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let device = decode_mount_field(fields.next()?);
            let mount_point = decode_mount_field(fields.next()?);
            let filesystem_type = fields.next()?.to_string();
            Some(MountEntry {
                device,
                mount_point,
                filesystem_type,
            })
        })
        .collect()
}

fn decode_mount_field(raw: &str) -> String {
    let mut buf: Vec<u8> = Vec::with_capacity(raw.len());
    let bytes = raw.as_bytes();
    let mut index = 0;

    while index < bytes.len() {
        if bytes[index] == b'\\'
            && index + 3 < bytes.len()
            && bytes[index + 1].is_ascii_digit()
            && bytes[index + 2].is_ascii_digit()
            && bytes[index + 3].is_ascii_digit()
        {
            let octal = &raw[index + 1..index + 4];
            if let Ok(value) = u8::from_str_radix(octal, 8) {
                buf.push(value);
                index += 4;
                continue;
            }
        }

        buf.push(bytes[index]);
        index += 1;
    }

    String::from_utf8_lossy(&buf).into_owned()
}

#[cfg(test)]
mod tests {
    use super::{
        cgroup_file_candidates, cpu_percent_between, decode_mount_field, parse_mounts,
        CgroupFilePaths, CpuSample, HostMetricsCollector, MountEntry,
    };

    #[test]
    fn cpu_percent_between_uses_busy_delta() {
        let previous = CpuSample {
            total: 100,
            idle: 20,
        };
        let current = CpuSample {
            total: 180,
            idle: 40,
        };

        assert_eq!(cpu_percent_between(previous, current), 75);
    }

    #[test]
    fn parse_cgroup_v2_cpu_limit_reads_quota() {
        assert_eq!(
            HostMetricsCollector::parse_cgroup_v2_cpu_limit("250000 100000"),
            Some(2)
        );
        assert_eq!(
            HostMetricsCollector::parse_cgroup_v2_cpu_limit("50000 100000"),
            Some(1)
        );
        assert_eq!(
            HostMetricsCollector::parse_cgroup_v2_cpu_limit("max 100000"),
            None
        );
    }

    #[test]
    fn parse_cgroup_memory_limit_ignores_unlimited() {
        assert_eq!(
            HostMetricsCollector::parse_cgroup_memory_limit("1073741824"),
            Some(1073741824)
        );
        assert_eq!(HostMetricsCollector::parse_cgroup_memory_limit("max"), None);
    }

    #[test]
    fn cgroup_file_candidates_resolves_v2_path_once() {
        let paths = cgroup_file_candidates(
            "0::/kubepods.slice/pod123/container456\n",
            std::path::Path::new("/sys/fs/cgroup"),
            "cpu.max",
        );
        assert_eq!(
            paths,
            vec![std::path::PathBuf::from(
                "/sys/fs/cgroup/kubepods.slice/pod123/container456/cpu.max"
            )]
        );
    }

    #[test]
    fn cgroup_file_paths_detects_v2_files_from_cached_proc_cgroup_content() {
        let paths = CgroupFilePaths::from_proc_self_cgroup(
            "0::/kubepods.slice/pod-a/container-a\n",
            "/sys/fs/cgroup",
        );

        assert_eq!(
            paths.cpu_max,
            vec![std::path::PathBuf::from(
                "/sys/fs/cgroup/kubepods.slice/pod-a/container-a/cpu.max"
            )]
        );
        assert_eq!(
            paths.memory_current,
            vec![std::path::PathBuf::from(
                "/sys/fs/cgroup/kubepods.slice/pod-a/container-a/memory.current"
            )]
        );
    }

    fn cgroup_fixture(max: &str, current: &str, stat: Option<&str>) -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        let pod = dir.path().join("pod-a");
        std::fs::create_dir_all(&pod).expect("cgroup dir");
        std::fs::write(pod.join("memory.max"), max).expect("memory.max");
        std::fs::write(pod.join("memory.current"), current).expect("memory.current");
        if let Some(stat) = stat {
            std::fs::write(pod.join("memory.stat"), stat).expect("memory.stat");
        }
        dir
    }

    fn collector_for(dir: &tempfile::TempDir) -> HostMetricsCollector {
        HostMetricsCollector {
            previous_cpu: Default::default(),
            cgroup_files: std::sync::Arc::new(CgroupFilePaths::from_proc_self_cgroup(
                "0::/pod-a\n",
                dir.path(),
            )),
        }
    }

    #[test]
    fn cgroup_file_paths_detects_memory_stat_next_to_memory_current() {
        let paths = CgroupFilePaths::from_proc_self_cgroup(
            "0::/kubepods.slice/pod-a/container-a\n",
            "/sys/fs/cgroup",
        );

        assert_eq!(
            paths.memory_stat,
            vec![std::path::PathBuf::from(
                "/sys/fs/cgroup/kubepods.slice/pod-a/container-a/memory.stat"
            )]
        );
    }

    #[test]
    fn parse_memory_stat_inactive_file_reads_v2_key() {
        assert_eq!(
            HostMetricsCollector::parse_memory_stat_inactive_file(
                "anon 150000\nfile 100000\nactive_file 50000\ninactive_file 50000\n"
            ),
            Some(50000)
        );
    }

    #[test]
    fn parse_memory_stat_inactive_file_prefers_v1_hierarchical_key() {
        assert_eq!(
            HostMetricsCollector::parse_memory_stat_inactive_file(
                "cache 90000\ninactive_file 10000\ntotal_inactive_file 40000\n"
            ),
            Some(40000)
        );
    }

    #[test]
    fn parse_memory_stat_inactive_file_is_absent_without_the_key() {
        assert_eq!(
            HostMetricsCollector::parse_memory_stat_inactive_file("anon 150000\nfile 100000\n"),
            None
        );
        assert_eq!(
            HostMetricsCollector::parse_memory_stat_inactive_file("inactive_file lots\n"),
            None
        );
    }

    #[test]
    fn cgroup_memory_publishes_working_set_and_keeps_raw_used() {
        let dir = cgroup_fixture(
            "1000000\n",
            "250000\n",
            Some("anon 150000\nfile 100000\nactive_file 50000\ninactive_file 50000\n"),
        );

        let memory = collector_for(&dir).read_memory(u64::MAX, 0);

        assert_eq!(memory.total_bytes, 1000000);
        assert_eq!(memory.used_bytes, 250000);
        assert_eq!(memory.working_set_bytes, Some(200000));
    }

    #[test]
    fn cgroup_memory_working_set_saturates_at_zero() {
        let dir = cgroup_fixture("1000000\n", "40000\n", Some("inactive_file 50000\n"));

        let memory = collector_for(&dir).read_memory(u64::MAX, 0);

        assert_eq!(memory.used_bytes, 40000);
        assert_eq!(memory.working_set_bytes, Some(0));
    }

    #[test]
    fn cgroup_memory_without_readable_stat_leaves_working_set_absent() {
        let dir = cgroup_fixture("1000000\n", "250000\n", None);

        let memory = collector_for(&dir).read_memory(u64::MAX, 0);

        assert_eq!(memory.used_bytes, 250000);
        assert_eq!(memory.working_set_bytes, None);
    }

    #[test]
    fn host_memory_without_cgroup_limit_leaves_working_set_absent() {
        let dir = cgroup_fixture("max\n", "250000\n", Some("inactive_file 50000\n"));

        let memory = collector_for(&dir).read_memory(8000000, 3000000);

        assert_eq!(memory.total_bytes, 8000000);
        assert_eq!(memory.used_bytes, 3000000);
        assert_eq!(memory.working_set_bytes, None);
        assert_eq!(memory.unreclaimable_bytes, None);
    }

    const GIB: u64 = 1024 * 1024 * 1024;

    /// memory.stat measured on wzcn4 on 2026-11-22 around 06:50Z (OPSAI-6555):
    /// total 126 GiB, memory.current 117 GiB, anon 11 GiB, file 104 GiB
    /// (active_file 100, inactive_file 3, file_mapped 11). The working set
    /// reports 114 GiB (90%) because it counts the active, unmapped page cache;
    /// subtracting BOTH file caches reports 14 GiB (11%), the memory the
    /// container actually holds.
    const WZCN4_MEMORY_STAT: &str = "\
anon 11811160064
file 111669149696
active_file 107374182400
inactive_file 3221225472
file_mapped 11811160064
shmem 1073741824
file_dirty 134217728
file_writeback 67108864
kernel_stack 16777216
pagetables 536870912
percpu 8388608
sock 33554432
slab_reclaimable 1073741824
slab_unreclaimable 268435456
";

    /// memory.current - active_file - inactive_file on the wzcn4 shape:
    /// 117 GiB - 100 GiB - 3 GiB = 14 GiB (~11% of the 126 GiB limit), not the
    /// ~24 GiB (19%) the old summed anon + file_mapped + kernel formula gave.
    const WZCN4_UNRECLAIMABLE_BYTES: u64 = 14 * 1024 * 1024 * 1024;

    #[test]
    fn parse_memory_stat_active_file_reads_v2_key() {
        assert_eq!(
            HostMetricsCollector::parse_memory_stat_active_file(
                "anon 150000\nfile 100000\nactive_file 50000\ninactive_file 50000\n"
            ),
            Some(50000)
        );
    }

    #[test]
    fn parse_memory_stat_active_file_prefers_v1_hierarchical_key() {
        // cgroup v1 reports `total_<key>` hierarchical values; like
        // total_inactive_file for the working set, they win per component.
        assert_eq!(
            HostMetricsCollector::parse_memory_stat_active_file(
                "file 90000\nactive_file 10000\ntotal_active_file 40000\n"
            ),
            Some(40000)
        );
    }

    #[test]
    fn parse_memory_stat_active_file_is_absent_without_the_key() {
        assert_eq!(
            HostMetricsCollector::parse_memory_stat_active_file("anon 150000\nfile 100000\n"),
            None
        );
        assert_eq!(
            HostMetricsCollector::parse_memory_stat_active_file("active_file lots\n"),
            None
        );
    }

    #[test]
    fn cgroup_memory_publishes_unreclaimable_next_to_raw_and_working_set() {
        let dir = cgroup_fixture("135291469824\n", "125627793408\n", Some(WZCN4_MEMORY_STAT));

        let memory = collector_for(&dir).read_memory(u64::MAX, 0);

        assert_eq!(memory.total_bytes, 126 * GIB);
        assert_eq!(memory.used_bytes, 117 * GIB);
        assert_eq!(memory.working_set_bytes, Some(114 * GIB));
        assert_eq!(memory.unreclaimable_bytes, Some(WZCN4_UNRECLAIMABLE_BYTES));
        assert_eq!(memory.unreclaimable_bytes.unwrap() / GIB, 14);
    }

    #[test]
    fn cgroup_memory_unreclaimable_is_absent_without_either_file_figure() {
        // Without both file figures the unreclaimable figure is unknown:
        // None, never zero, and the scheduler falls back to the working set.
        let only_inactive = cgroup_fixture("1000000\n", "250000\n", Some("inactive_file 50000\n"));
        assert_eq!(
            collector_for(&only_inactive)
                .read_memory(u64::MAX, 0)
                .unreclaimable_bytes,
            None
        );

        let only_active = cgroup_fixture("1000000\n", "250000\n", Some("active_file 50000\n"));
        assert_eq!(
            collector_for(&only_active)
                .read_memory(u64::MAX, 0)
                .unreclaimable_bytes,
            None
        );

        let no_stat = cgroup_fixture("1000000\n", "250000\n", None);
        assert_eq!(
            collector_for(&no_stat)
                .read_memory(u64::MAX, 0)
                .unreclaimable_bytes,
            None
        );
    }

    #[test]
    fn cgroup_memory_unreclaimable_saturates_at_zero_and_clamps_at_the_limit() {
        // Both file caches together exceed memory.current: the subtraction
        // saturates at zero instead of wrapping.
        let dir = cgroup_fixture(
            "1000000\n",
            "100000\n",
            Some("active_file 80000\ninactive_file 80000\n"),
        );
        let memory = collector_for(&dir).read_memory(u64::MAX, 0);
        assert_eq!(memory.used_bytes, 100000);
        assert_eq!(memory.unreclaimable_bytes, Some(0));

        // memory.current above the cgroup limit is clamped at the limit.
        let dir = cgroup_fixture(
            "100000\n",
            "200000\n",
            Some("active_file 0\ninactive_file 0\n"),
        );
        let memory = collector_for(&dir).read_memory(u64::MAX, 0);
        assert_eq!(memory.used_bytes, 100000);
        assert_eq!(memory.unreclaimable_bytes, Some(100000));
    }

    #[test]
    fn decode_mount_field_unescapes_spaces() {
        assert_eq!(decode_mount_field("/var/lib/my\\040dir"), "/var/lib/my dir");
    }

    #[test]
    fn decode_mount_field_handles_multibyte_utf8_octal_escapes() {
        // 'é' is U+00E9, encoded in UTF-8 as 0xC3 0xA9 → octal \303\251
        assert_eq!(decode_mount_field("/mnt/caf\\303\\251"), "/mnt/café");
    }

    #[test]
    fn parse_mounts_extracts_device_mount_and_fs_type() {
        let mounts = parse_mounts("/dev/root / ext4 rw 0 0\nproc /proc proc rw 0 0\n");
        assert_eq!(
            mounts,
            vec![
                MountEntry {
                    device: "/dev/root".to_string(),
                    mount_point: "/".to_string(),
                    filesystem_type: "ext4".to_string(),
                },
                MountEntry {
                    device: "proc".to_string(),
                    mount_point: "/proc".to_string(),
                    filesystem_type: "proc".to_string(),
                },
            ]
        );
    }

    /// Node `xjrbh`, an empty node (0 sandboxes), measured on 2026-12-07 around
    /// 10:55Z (OPSAI-10061): raw used was 50% of the 115324 MiB runtime cgroup
    /// limit, the working set 4%, and the summed anon + file_mapped + kernel
    /// figure 48% — while the host `/proc/meminfo` published MemAvailable 127.5
    /// of 131.9 GB, about 3.5% really held. The summed formula reports 48%
    /// because it counts the ~51.8 GiB of INACTIVE page cache as unreclaimable;
    /// subtracting both file caches gives the ~3.5% MemAvailable sees, and the
    /// 0.5 GiB of ACTIVE cache no longer hides in the figure either.
    const XJRBH_MEMORY_MAX: u64 = 120_925_978_624; // 115324 MiB, the Guaranteed runtime pod limit
    const XJRBH_MEMORY_CURRENT: u64 = 60_462_989_312; // raw 50% of the limit
    const XJRBH_MEMORY_STAT: &str = "\
anon 1500000000
file 56422580101
active_file 604629893
inactive_file 55625950208
file_mapped 55000000000
shmem 46000000
file_dirty 128000000
file_writeback 64000000
kernel_stack 16777216
pagetables 536870912
percpu 8388608
sock 33554432
slab_reclaimable 1073741824
slab_unreclaimable 268435456
";
    /// memory.current - active_file - inactive_file, ~3.5% of the limit.
    const XJRBH_UNRECLAIMABLE_BYTES: u64 = 4_232_409_211;

    #[test]
    fn cgroup_memory_unreclaimable_subtracts_both_file_caches() {
        let dir = cgroup_fixture("120925978624\n", "60462989312\n", Some(XJRBH_MEMORY_STAT));

        let memory = collector_for(&dir).read_memory(u64::MAX, 0);

        assert_eq!(memory.total_bytes, XJRBH_MEMORY_MAX);
        assert_eq!(memory.used_bytes, XJRBH_MEMORY_CURRENT);
        // The working set is current - inactive_file: 4% of the limit.
        assert_eq!(memory.working_set_bytes, Some(4_837_039_104));
        // The empty node is ~3.5% unreclaimable, not the ~48% the summed
        // anon + file_mapped + kernel figure reports (57_602_026_624).
        assert_eq!(memory.unreclaimable_bytes, Some(XJRBH_UNRECLAIMABLE_BYTES));
        assert!(memory.unreclaimable_bytes.unwrap() * 10 < XJRBH_MEMORY_MAX);
    }
}
