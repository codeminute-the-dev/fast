//! The few things done differently on Linux and on Windows.

use std::fs::File;
use std::io;
use std::path::Path;

// ------------------------------------------------------------- data files

#[cfg(unix)]
pub fn read_exact_at(f: &File, buf: &mut [u8], off: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(f, buf, off)
}

#[cfg(unix)]
pub fn write_all_at(f: &File, buf: &[u8], off: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(f, buf, off)
}

#[cfg(windows)]
pub fn read_exact_at(f: &File, mut buf: &mut [u8], mut off: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        match f.seek_read(buf, off) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => {
                buf = &mut std::mem::take(&mut buf)[n..];
                off += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(windows)]
pub fn write_all_at(f: &File, mut buf: &[u8], mut off: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        match f.seek_write(buf, off) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => {
                buf = &buf[n..];
                off += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// A data file was just created. Linux files are sparse anyway; on Windows,
/// without this, writing a piece near the end of a big file first fills
/// everything before it with zeros.
#[cfg(unix)]
pub fn new_file(_f: &File) {}

#[cfg(windows)]
pub fn new_file(f: &File) {
    use std::os::windows::io::AsRawHandle;
    const FSCTL_SET_SPARSE: u32 = 0x0009_00C4;
    let mut got = 0u32;
    // SAFETY: a valid handle, no input or output buffers.
    unsafe {
        win::DeviceIoControl(f.as_raw_handle(), FSCTL_SET_SPARSE, std::ptr::null(), 0, std::ptr::null_mut(), 0, &mut got, std::ptr::null_mut());
    }
}

/// Disk space a file really takes (less than its size while it's sparse).
#[cfg(unix)]
pub fn allocated(path: &Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).ok().map(|m| m.blocks() * 512)
}

#[cfg(windows)]
pub fn allocated(path: &Path) -> Option<u64> {
    let m = std::fs::metadata(path).ok()?;
    let w = win::wide(path.as_os_str());
    let mut hi = 0u32;
    // SAFETY: a NUL-terminated path and a valid out pointer.
    let lo = unsafe { win::GetCompressedFileSizeW(w.as_ptr(), &mut hi) };
    if lo == u32::MAX && io::Error::last_os_error().raw_os_error() != Some(0) {
        return Some(m.len());
    }
    Some((hi as u64) << 32 | lo as u64)
}

/// Bytes free for us on the drive holding `path` (or its nearest existing
/// parent).
pub fn free_space(path: &Path) -> Option<u64> {
    let mut p = path.to_path_buf();
    while !p.exists() {
        p = p.parent()?.to_path_buf();
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let c = std::ffi::CString::new(p.as_os_str().as_bytes()).ok()?;
        // SAFETY: a NUL-terminated path and a zeroed struct to fill.
        unsafe {
            let mut s: libc::statvfs = std::mem::zeroed();
            if libc::statvfs(c.as_ptr(), &mut s) != 0 {
                return None;
            }
            Some(s.f_bavail as u64 * s.f_frsize as u64)
        }
    }
    #[cfg(windows)]
    {
        let w = win::wide(p.as_os_str());
        let mut free = 0u64;
        // SAFETY: a NUL-terminated path and a valid out pointer.
        let ok = unsafe { win::GetDiskFreeSpaceExW(w.as_ptr(), &mut free, std::ptr::null_mut(), std::ptr::null_mut()) };
        (ok != 0).then_some(free)
    }
}

// ------------------------------------------------------------- the rest

/// (weekday with 0 = Sunday, hour, minute) in local time.
pub fn local_time() -> (u32, u32, u32) {
    // SAFETY: time() with no out pointer, then a zeroed tm filled in.
    unsafe {
        let t = libc::time(std::ptr::null_mut());
        let mut tm: libc::tm = std::mem::zeroed();
        #[cfg(unix)]
        libc::localtime_r(&t, &mut tm);
        #[cfg(windows)]
        libc::localtime_s(&mut tm, &t);
        (tm.tm_wday as u32, tm.tm_hour as u32, tm.tm_min as u32)
    }
}

/// A message box for when fasT can't even start (Windows, where nobody sees
/// what the window-less program prints).
#[cfg(windows)]
pub fn alert(title: &str, body: &str) {
    let t = win::wide(std::ffi::OsStr::new(title));
    let b = win::wide(std::ffi::OsStr::new(body));
    const MB_ICONERROR: u32 = 0x10;
    // SAFETY: NUL-terminated strings, no owner window.
    unsafe {
        win::MessageBoxW(std::ptr::null_mut(), b.as_ptr(), t.as_ptr(), MB_ICONERROR);
    }
}

/// Waits until process `pid` has exited, at most `limit` (a restarted fasT
/// waits for the copy it replaces).
#[cfg(unix)]
pub fn wait_for_exit(pid: u32, limit: std::time::Duration) {
    let end = std::time::Instant::now() + limit;
    while std::time::Instant::now() < end {
        // SAFETY: signal 0 only asks whether the process exists.
        if unsafe { libc::kill(pid as libc::pid_t, 0) } != 0 {
            return;
        }
        // Exited but not yet collected by its parent counts as gone.
        #[cfg(target_os = "linux")]
        if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) {
            if stat.rsplit_once(')').is_some_and(|(_, rest)| rest.trim_start().starts_with('Z')) {
                return;
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

#[cfg(windows)]
pub fn wait_for_exit(pid: u32, limit: std::time::Duration) {
    const SYNCHRONIZE: u32 = 0x0010_0000;
    // SAFETY: a handle we opened and close again; a null one means the
    // process is already gone.
    unsafe {
        let h = win::OpenProcess(SYNCHRONIZE, 0, pid);
        if h.is_null() {
            return;
        }
        win::WaitForSingleObject(h, limit.as_millis().min(u32::MAX as u128) as u32);
        win::CloseHandle(h);
    }
}

/// Start with Windows: a value under the current user's Run key.
#[cfg(windows)]
pub mod autostart {
    use super::win;
    use std::ffi::OsStr;
    use std::io;

    const RUN: &str = r"Software\Microsoft\Windows\CurrentVersion\Run";
    const NAME: &str = "fasT";

    pub fn enabled() -> bool {
        let (key, name) = (win::wide(OsStr::new(RUN)), win::wide(OsStr::new(NAME)));
        let mut size = 0u32;
        const RRF_RT_REG_SZ: u32 = 2;
        // SAFETY: NUL-terminated names; only the size is asked for.
        unsafe { win::RegGetValueW(win::HKCU, key.as_ptr(), name.as_ptr(), RRF_RT_REG_SZ, std::ptr::null_mut(), std::ptr::null_mut(), &mut size) == 0 }
    }

    /// The window program (fasT.exe) even when asked from fast-cli.exe.
    fn command() -> String {
        let exe = std::env::current_exe().unwrap_or_else(|_| "fasT.exe".into());
        let gui = exe.with_file_name("fasT.exe");
        let exe = if gui.exists() { gui } else { exe };
        format!("\"{}\" --background", exe.display())
    }

    pub fn set(on: bool) -> io::Result<()> {
        let (key, name) = (win::wide(OsStr::new(RUN)), win::wide(OsStr::new(NAME)));
        // SAFETY: NUL-terminated names; the data is a NUL-terminated UTF-16
        // string whose byte length (with the NUL) is passed along.
        let r = unsafe {
            if on {
                let data = win::wide(OsStr::new(&command()));
                const REG_SZ: u32 = 1;
                win::RegSetKeyValueW(win::HKCU, key.as_ptr(), name.as_ptr(), REG_SZ, data.as_ptr().cast(), (data.len() * 2) as u32)
            } else {
                match win::RegDeleteKeyValueW(win::HKCU, key.as_ptr(), name.as_ptr()) {
                    2 => 0, // wasn't there
                    r => r,
                }
            }
        };
        if r == 0 { Ok(()) } else { Err(io::Error::from_raw_os_error(r)) }
    }
}

/// Default IPv4 gateway: the next hop towards the internet.
#[cfg(windows)]
pub fn gateway() -> Option<std::net::Ipv4Addr> {
    let mut row = win::MibIpForwardRow::default();
    let dest = u32::from_ne_bytes([1, 1, 1, 1]);
    // SAFETY: a valid out struct of the documented layout.
    if unsafe { win::GetBestRoute(dest, 0, &mut row) } != 0 || row.next_hop == 0 {
        return None;
    }
    Some(std::net::Ipv4Addr::from(row.next_hop.to_ne_bytes()))
}

#[cfg(windows)]
#[allow(non_snake_case)]
mod win {
    use std::ffi::c_void;

    pub type Handle = *mut c_void;
    pub const HKCU: Handle = 0x8000_0001u32 as i32 as isize as Handle;

    pub fn wide(s: &std::ffi::OsStr) -> Vec<u16> {
        use std::os::windows::ffi::OsStrExt;
        s.encode_wide().chain(Some(0)).collect()
    }

    #[repr(C)]
    #[derive(Default)]
    pub struct MibIpForwardRow {
        pub dest: u32,
        pub mask: u32,
        pub policy: u32,
        pub next_hop: u32,
        pub if_index: u32,
        pub kind: u32,
        pub proto: u32,
        pub age: u32,
        pub next_hop_as: u32,
        pub metric: [u32; 5],
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        pub fn DeviceIoControl(h: Handle, code: u32, inb: *const c_void, ins: u32, outb: *mut c_void, outs: u32, got: *mut u32, ov: *mut c_void) -> i32;
        pub fn GetCompressedFileSizeW(path: *const u16, high: *mut u32) -> u32;
        pub fn GetDiskFreeSpaceExW(path: *const u16, free: *mut u64, total: *mut u64, total_free: *mut u64) -> i32;
        pub fn OpenProcess(access: u32, inherit: i32, pid: u32) -> Handle;
        pub fn WaitForSingleObject(h: Handle, ms: u32) -> u32;
        pub fn CloseHandle(h: Handle) -> i32;
    }
    #[link(name = "user32")]
    unsafe extern "system" {
        pub fn MessageBoxW(owner: Handle, text: *const u16, caption: *const u16, kind: u32) -> i32;
    }
    #[link(name = "advapi32")]
    unsafe extern "system" {
        pub fn RegGetValueW(key: Handle, sub: *const u16, value: *const u16, flags: u32, kind: *mut u32, data: *mut c_void, size: *mut u32) -> i32;
        pub fn RegSetKeyValueW(key: Handle, sub: *const u16, value: *const u16, kind: u32, data: *const c_void, size: u32) -> i32;
        pub fn RegDeleteKeyValueW(key: Handle, sub: *const u16, value: *const u16) -> i32;
    }
    #[link(name = "iphlpapi")]
    unsafe extern "system" {
        pub fn GetBestRoute(dest: u32, src: u32, row: *mut MibIpForwardRow) -> u32;
    }
}

/// Give memory we have freed back to the system. glibc keeps what each thread
/// freed for that thread to use again, and with block buffers passing through
/// dozens of threads that grew to gigabytes over a few days.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub fn trim_memory() {
    unsafe { libc::malloc_trim(0) };
}
#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub fn trim_memory() {}
