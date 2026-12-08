//! Chat between fasT users on the same torrent, over the fasT protocol.
//!
//! Nobody can message you until both of you have agreed: one asks, the
//! other accepts. Your messages go to everyone on that torrent you are
//! chatting with, and you see only messages from them; nothing is passed
//! along to people who never agreed to talk to each other. Chats live in
//! memory only and are gone when fasT quits.

use crate::metainfo::Hash;
use crate::peer::PeerKey;
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

/// Longest message, in characters.
pub const MAX_TEXT: usize = 500;
/// Longest name, in characters.
pub const MAX_NAME: usize = 32;
/// Longest "about you", in characters.
pub const MAX_ABOUT: usize = 200;
const KEEP_LINES: usize = 2000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum State {
    #[default]
    None,
    /// We asked; waiting for them.
    Asked,
    /// They asked; waiting for us.
    Invited,
    /// Both agreed.
    Open,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Mine,
    Theirs,
    /// Who joined, left, declined...
    Note,
}

#[derive(Clone, Debug)]
pub struct Line {
    /// Counts up over the whole run.
    pub id: u64,
    pub torrent: Hash,
    pub who: String,
    pub text: String,
    pub kind: Kind,
    /// "14:05"
    pub time: String,
}

#[derive(Clone, Debug)]
pub struct Invite {
    pub torrent: Hash,
    pub torrent_name: String,
    pub peer: PeerKey,
    pub who: String,
}

#[derive(Default)]
struct Book {
    next_id: u64,
    lines: VecDeque<Line>,
    invites: Vec<Invite>,
    unread: HashMap<Hash, usize>,
}

/// Every chat of this run, for the window to show.
#[derive(Default)]
pub struct Chats {
    book: Mutex<Book>,
    /// Goes up whenever anything changes.
    seq: AtomicU64,
}

fn clock() -> String {
    let (_, minute) = crate::session::local_now();
    format!("{:02}:{:02}", minute / 60, minute % 60)
}

impl Chats {
    pub fn seq(&self) -> u64 {
        self.seq.load(Ordering::Relaxed)
    }

    /// Tell the window something changed (also after a peer's chat state does).
    pub fn changed(&self) {
        self.seq.fetch_add(1, Ordering::Relaxed);
    }

    pub fn line(&self, torrent: Hash, who: &str, text: &str, kind: Kind) {
        let mut b = self.book.lock().unwrap();
        b.next_id += 1;
        let id = b.next_id;
        b.lines.push_back(Line { id, torrent, who: who.to_string(), text: text.to_string(), kind, time: clock() });
        while b.lines.len() > KEEP_LINES {
            b.lines.pop_front();
        }
        if kind == Kind::Theirs {
            *b.unread.entry(torrent).or_default() += 1;
        }
        drop(b);
        self.changed();
    }

    pub fn note(&self, torrent: Hash, text: &str) {
        self.line(torrent, "", text, Kind::Note);
    }

    pub fn invite(&self, inv: Invite) {
        let mut b = self.book.lock().unwrap();
        b.invites.retain(|i| !(i.torrent == inv.torrent && i.peer == inv.peer));
        b.invites.push(inv);
        drop(b);
        self.changed();
    }

    pub fn drop_invite(&self, torrent: Hash, peer: PeerKey) {
        let mut b = self.book.lock().unwrap();
        let before = b.invites.len();
        b.invites.retain(|i| !(i.torrent == torrent && i.peer == peer));
        let gone = b.invites.len() != before;
        drop(b);
        if gone {
            self.changed();
        }
    }

    /// Forget a removed torrent's chat.
    pub fn forget(&self, torrent: Hash) {
        let mut b = self.book.lock().unwrap();
        b.lines.retain(|l| l.torrent != torrent);
        b.invites.retain(|i| i.torrent != torrent);
        b.unread.remove(&torrent);
        drop(b);
        self.changed();
    }

    /// The lines of one torrent's chat that came after line `after`.
    pub fn lines_after(&self, torrent: Hash, after: u64) -> Vec<Line> {
        self.book.lock().unwrap().lines.iter().filter(|l| l.torrent == torrent && l.id > after).cloned().collect()
    }

    /// Requests waiting for an answer, on every torrent.
    pub fn waiting(&self) -> usize {
        self.book.lock().unwrap().invites.len()
    }

    pub fn invites(&self) -> Vec<Invite> {
        self.book.lock().unwrap().invites.clone()
    }


    pub fn unread(&self, torrent: Hash) -> usize {
        self.book.lock().unwrap().unread.get(&torrent).copied().unwrap_or(0)
    }

    pub fn mark_read(&self, torrent: Hash) {
        let had = self.book.lock().unwrap().unread.remove(&torrent).is_some();
        if had {
            self.changed();
        }
    }
}

/// Invisible characters that change how text around them is shown:
/// direction overrides (which can make "Ana (1.2.3.4)" read as something
/// else), zero-width characters and the like.
fn invisible(c: char) -> bool {
    matches!(c as u32,
        0x00AD | 0x034F | 0x061C | 0x115F | 0x1160 | 0x17B4 | 0x17B5 | 0x180B..=0x180F
        | 0x200B | 0x200E | 0x200F | 0x202A..=0x202E | 0x2060..=0x206F | 0x3164
        | 0xFEFF | 0xFFA0 | 0xFFF0..=0xFFFB | 0x1D173..=0x1D17A | 0xE0000..=0xE0FFF)
}

/// One line of text: no control or invisible characters, newlines become
/// spaces, runs of spaces shrink to one.
pub fn clean(s: &str, max: usize) -> String {
    let mut out = String::new();
    let mut space = false;
    for c in s.chars().filter(|&c| !invisible(c)) {
        let c = if c.is_control() || c.is_whitespace() { ' ' } else { c };
        if c == ' ' && space {
            continue;
        }
        space = c == ' ';
        out.push(c);
    }
    out.trim().chars().take(max).collect::<String>().trim_end().to_string()
}

/// How a peer is shown in chat: the name it gives, always with its
/// address, so nobody can pass for someone else.
pub fn who(name: &str, addr: &std::net::SocketAddr) -> String {
    if name.is_empty() { addr.to_string() } else { format!("{name} ({})", addr.ip()) }
}

/// Spam guard: at most `n` messages per `secs` seconds.
#[derive(Default)]
pub struct Rate {
    times: VecDeque<std::time::Instant>,
}

impl Rate {
    pub fn allow(&mut self, n: usize, secs: u64) -> bool {
        let now = std::time::Instant::now();
        while self.times.front().is_some_and(|t| now.duration_since(*t).as_secs() >= secs) {
            self.times.pop_front();
        }
        if self.times.len() >= n {
            return false;
        }
        self.times.push_back(now);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleans_text() {
        assert_eq!(clean("  hi\nthere\x07 ", 100), "hi there");
        assert_eq!(clean("abcdef", 3), "abc");
        assert_eq!(clean("ćao 👋", 10), "ćao 👋");
        assert_eq!(clean("Ana\u{202E}4.3.2.1\u{200B}", 32), "Ana4.3.2.1", "no direction tricks");
        assert_eq!(clean("a\u{2028}b   c", 32), "a b c");
        assert_eq!(clean("👨‍👩‍👧 family ❤️", 32), "👨‍👩‍👧 family ❤️", "emoji joiners and variants stay");
    }

    #[test]
    fn rate_limits() {
        let mut r = Rate::default();
        assert!((0..5).all(|_| r.allow(5, 10)));
        assert!(!r.allow(5, 10));
    }
}
