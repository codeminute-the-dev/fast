//! Maps pieces onto files and does the disk reads, writes and hash checks.
//! All methods are blocking; callers run them on the blocking thread pool.

use crate::metainfo::{Info, sha1};
use std::fs::{File, OpenOptions};
use std::io;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

pub struct Storage {
    pub base: PathBuf,
    pub info: Arc<Info>,
    handles: Mutex<Vec<Option<Arc<File>>>>,
    open_count: Mutex<usize>,
    last_used: Mutex<std::time::Instant>,
}

/// Open files per torrent; idle torrents close theirs (see close_idle), so
/// hundreds of torrents don't run the process out of file descriptors.
const MAX_OPEN: usize = 32;

/// Bytes free for us on the filesystem holding `path` (or its nearest
/// existing parent).
pub fn free_space(path: &std::path::Path) -> Option<u64> {
    crate::platform::free_space(path)
}

pub struct Segment {
    pub file: usize,
    pub file_offset: u64,
    pub len: usize,
}

impl Storage {
    pub fn new(base: PathBuf, info: Arc<Info>) -> Self {
        let n = info.files.len();
        Storage {
            base,
            info,
            handles: Mutex::new(vec![None; n]),
            open_count: Mutex::new(0),
            last_used: Mutex::new(std::time::Instant::now()),
        }
    }

    pub fn file_path(&self, i: usize) -> PathBuf {
        self.base.join(&self.info.files[i].path)
    }

    /// The file pieces of the byte range [offset, offset + len).
    pub fn segments(&self, offset: u64, len: usize) -> Vec<Segment> {
        let files = &self.info.files;
        // First file whose end is past `offset`.
        let mut i = files.partition_point(|f| f.offset + f.length <= offset);
        let mut out = Vec::new();
        let mut pos = offset;
        let end = offset + len as u64;
        while pos < end && i < files.len() {
            let f = &files[i];
            let f_end = f.offset + f.length;
            if f.length > 0 {
                let take = (end.min(f_end) - pos) as usize;
                out.push(Segment { file: i, file_offset: pos - f.offset, len: take });
                pos += take as u64;
            }
            i += 1;
        }
        out
    }

    fn handle(&self, i: usize, create: bool) -> io::Result<Arc<File>> {
        *self.last_used.lock().unwrap() = std::time::Instant::now();
        let mut h = self.handles.lock().unwrap();
        if let Some(f) = &h[i] {
            return Ok(f.clone());
        }
        let path = self.file_path(i);
        let file = if create {
            if let Some(dir) = path.parent() {
                std::fs::create_dir_all(dir)?;
            }
            let f = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(&path)?;
            if f.metadata().map(|m| m.len() == 0).unwrap_or(false) {
                crate::platform::new_file(&f);
            }
            f
        } else {
            match OpenOptions::new().read(true).write(true).open(&path) {
                Ok(f) => f,
                // Read-only data (seeding from a read-only place): don't cache.
                Err(e) if e.kind() == io::ErrorKind::PermissionDenied => return Ok(Arc::new(File::open(&path)?)),
                Err(e) => return Err(e),
            }
        };
        let mut count = self.open_count.lock().unwrap();
        if *count >= MAX_OPEN {
            for slot in h.iter_mut() {
                *slot = None;
            }
            *count = 0;
        }
        *count += 1;
        let f = Arc::new(file);
        h[i] = Some(f.clone());
        Ok(f)
    }

    pub fn close_idle(&self, idle: std::time::Duration) {
        if self.last_used.lock().unwrap().elapsed() > idle && *self.open_count.lock().unwrap() > 0 {
            self.close_all();
        }
    }

    pub fn close_all(&self) {
        let mut h = self.handles.lock().unwrap();
        for slot in h.iter_mut() {
            *slot = None;
        }
        *self.open_count.lock().unwrap() = 0;
    }

    pub fn write_piece(&self, index: usize, data: &[u8]) -> io::Result<()> {
        let offset = index as u64 * self.info.piece_length as u64;
        let mut pos = 0;
        for seg in self.segments(offset, data.len()) {
            if !self.info.files[seg.file].pad {
                let f = self.handle(seg.file, true)?;
                crate::platform::write_all_at(&f, &data[pos..pos + seg.len], seg.file_offset)?;
            }
            pos += seg.len;
        }
        Ok(())
    }

    pub fn read(&self, index: usize, begin: u32, len: usize) -> io::Result<Vec<u8>> {
        let offset = index as u64 * self.info.piece_length as u64 + begin as u64;
        let mut out = vec![0u8; len];
        let mut pos = 0;
        for seg in self.segments(offset, len) {
            if !self.info.files[seg.file].pad {
                let f = self.handle(seg.file, false)?;
                crate::platform::read_exact_at(&f, &mut out[pos..pos + seg.len], seg.file_offset)?;
            }
            pos += seg.len;
        }
        Ok(out)
    }

    /// Hash a piece that is already on disk. Missing or short files count
    /// as "not there yet", not as an error.
    pub fn check_piece(&self, index: usize) -> bool {
        let len = self.info.piece_size(index) as usize;
        match self.read(index, 0, len) {
            Ok(data) => sha1(&data) == self.info.pieces[index],
            Err(_) => false,
        }
    }

    /// True if any file of the torrent exists on disk.
    pub fn any_file_exists(&self) -> bool {
        (0..self.info.files.len()).any(|i| !self.info.files[i].pad && self.file_path(i).exists())
    }

    /// Create empty files (no piece will ever write them).
    pub fn create_empty_files(&self) {
        for (i, f) in self.info.files.iter().enumerate() {
            if f.length == 0 && !f.pad {
                let p = self.file_path(i);
                if let Some(d) = p.parent() {
                    let _ = std::fs::create_dir_all(d);
                }
                let _ = OpenOptions::new().write(true).create(true).truncate(false).open(p);
            }
        }
    }

    /// Disk blocks really used by this torrent's files (they are sparse).
    pub fn allocated_bytes(&self) -> u64 {
        (0..self.info.files.len()).filter_map(|i| crate::platform::allocated(&self.file_path(i))).sum()
    }

    /// (size, mtime) of each file, used to tell if saved resume data still
    /// matches what is on disk.
    pub fn file_stamps(&self) -> Vec<(u64, i64)> {
        (0..self.info.files.len())
            .map(|i| match std::fs::metadata(self.file_path(i)) {
                Ok(m) => {
                    // Nanoseconds since 1970, the same on every system.
                    let t = m.modified().ok().and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok());
                    (m.len(), t.map_or(0, |d| d.as_nanos() as i64))
                }
                Err(_) => (0, 0),
            })
            .collect()
    }

    /// Delete the downloaded files and any folders left empty.
    pub fn delete_files(&self) {
        self.close_all();
        for i in 0..self.info.files.len() {
            let _ = std::fs::remove_file(self.file_path(i));
        }
        self.remove_empty_dirs();
    }

    /// Move the files under `to`, keeping their layout. On failure the files
    /// already moved go back, so nothing ends up split between two places.
    pub fn move_to(&self, to: &std::path::Path) -> io::Result<()> {
        self.close_all();
        let files: Vec<(PathBuf, PathBuf)> = (0..self.info.files.len())
            .filter(|&i| !self.info.files[i].pad)
            .map(|i| (self.file_path(i), to.join(&self.info.files[i].path)))
            .filter(|(src, _)| src.exists())
            .collect();
        for (_, dst) in &files {
            if dst.exists() {
                return Err(io::Error::new(io::ErrorKind::AlreadyExists, format!("{} is already there", dst.display())));
            }
        }
        std::fs::create_dir_all(to)?;
        let mut moved: Vec<(PathBuf, PathBuf)> = vec![];
        for (src, dst) in &files {
            if let Err(e) = move_file(src, dst) {
                for (s, d) in moved.iter().rev() {
                    let _ = move_file(d, s);
                }
                return Err(e);
            }
            moved.push((src.clone(), dst.clone()));
        }
        self.remove_empty_dirs();
        Ok(())
    }

    /// Remove folders of this torrent that are now empty, deepest first.
    fn remove_empty_dirs(&self) {
        let mut dirs = std::collections::BTreeSet::new();
        for i in 0..self.info.files.len() {
            let p = self.file_path(i);
            let mut d = p.parent().map(|d| d.to_path_buf());
            while let Some(dir) = d {
                if dir == self.base || !dir.starts_with(&self.base) {
                    break;
                }
                dirs.insert(dir.clone());
                d = dir.parent().map(|d| d.to_path_buf());
            }
        }
        for d in dirs.iter().rev() {
            let _ = std::fs::remove_dir(d);
        }
    }
}

/// Rename, or copy and delete when the target is on another disk.
fn move_file(src: &std::path::Path, dst: &std::path::Path) -> io::Result<()> {
    if let Some(d) = dst.parent() {
        std::fs::create_dir_all(d)?;
    }
    match std::fs::rename(src, dst) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::CrossesDevices => {
            if let Err(e) = std::fs::copy(src, dst) {
                let _ = std::fs::remove_file(dst);
                return Err(e);
            }
            std::fs::remove_file(src)
        }
        Err(e) => Err(e),
    }
}
