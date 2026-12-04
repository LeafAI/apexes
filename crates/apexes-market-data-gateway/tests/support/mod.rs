pub fn process_peak_rss_bytes() -> Option<u64> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        // `ru_maxrss` is KiB on Linux and bytes on macOS. Normalize the
        // platform-specific value so CI receipts are comparable in units.
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
        let result = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
        if result != 0 {
            return None;
        }
        let usage = unsafe { usage.assume_init() };
        let raw = u64::try_from(usage.ru_maxrss).ok()?;
        #[cfg(target_os = "linux")]
        {
            raw.checked_mul(1024)
        }
        #[cfg(target_os = "macos")]
        {
            Some(raw)
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        None
    }
}

pub fn percentile(samples: &[u64], percentile: u32) -> Option<u64> {
    if samples.is_empty() || percentile > 100 {
        return None;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let rank = ((sorted.len() - 1) * percentile as usize).div_ceil(100);
    sorted.get(rank).copied()
}
