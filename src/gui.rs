//! The desktop window: GTK4 + libadwaita. The engine runs on tokio threads;
//! the window reads its snapshots once a second and sends it commands.

use crate::metainfo::{Hash, Magnet, hex};
use crate::session::{self, Config, GeoStatus, Preset, Schedule, Session};
use crate::torrent::{Snapshot, State};
use crate::tui::{ago, duration, rate, size};
use crate::update;
use adw::prelude::*;
use gtk::{gdk, gio, glib, pango};
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

pub const APP_ID: &str = "app.fast.Fast";

const CSS: &str = r#"
.torrent-row { padding: 10px 14px 10px 12px; }
.torrent-name { font-weight: bold; }
.status-pill { font-size: smaller; font-weight: bold; padding: 1px 9px; border-radius: 999px; }
.status-pill.downloading { background: alpha(@accent_bg_color, 0.20); color: @accent_color; }
.status-pill.seeding { background: alpha(@success_color, 0.18); color: @success_color; }
.status-pill.waiting { background: alpha(@window_fg_color, 0.10); color: alpha(@window_fg_color, 0.75); }
.status-pill.warning { background: alpha(@warning_color, 0.18); color: @warning_color; }
.status-pill.error { background: alpha(@error_color, 0.18); color: @error_color; }
progressbar > trough, progressbar > trough > progress { min-height: 6px; border-radius: 3px; }
progressbar.seeding > trough > progress { background-color: @success_color; }
progressbar.waiting > trough > progress { background-color: alpha(@window_fg_color, 0.35); }
progressbar.warning > trough > progress { background-color: @warning_color; }
progressbar.error > trough > progress { background-color: @error_color; }
.speed, .table-cell, .numbers { font-feature-settings: "tnum"; }
.statusbar { padding: 3px 6px 3px 14px; font-size: smaller; }
.detail-key { color: alpha(@window_fg_color, 0.55); }
.table-head { font-weight: bold; font-size: smaller; color: alpha(@window_fg_color, 0.6); }
.piece-map { border-radius: 4px; }
.details-header { padding: 6px 12px; }
.details-name { font-weight: bold; }
.sidebar-count { font-size: smaller; color: alpha(@window_fg_color, 0.55); font-feature-settings: "tnum"; }
.graph { border-radius: 8px; background: alpha(@window_fg_color, 0.03); }
.graph-legend { font-feature-settings: "tnum"; }
.tracker-text { padding: 6px; }
.update-bar { padding: 6px 8px 6px 14px; background: alpha(@accent_bg_color, 0.16); }
"#;

#[derive(Clone, Copy, PartialEq)]
enum Filter {
    All,
    Downloading,
    Seeding,
    Queued,
    Paused,
    Errors,
}

const FILTERS: [(Filter, &str, &str); 6] = [
    (Filter::All, "All", "view-list-symbolic"),
    (Filter::Downloading, "Downloading", "go-down-symbolic"),
    (Filter::Seeding, "Seeding", "go-up-symbolic"),
    (Filter::Queued, "Queued", "alarm-symbolic"),
    (Filter::Paused, "Paused", "media-playback-pause-symbolic"),
    (Filter::Errors, "Errors", "dialog-warning-symbolic"),
];

fn matches(f: Filter, s: &Snapshot) -> bool {
    match f {
        Filter::All => true,
        Filter::Downloading => matches!(s.state, State::Downloading | State::Metadata | State::Checking),
        Filter::Seeding => s.state == State::Seeding,
        Filter::Queued => s.state == State::Queued,
        Filter::Paused => s.state == State::Paused,
        Filter::Errors => s.state == State::Error,
    }
}

const STATE_CLASSES: [&str; 5] = ["downloading", "seeding", "waiting", "warning", "error"];

fn status_of(s: &Snapshot, queue_pos: Option<usize>) -> (String, &'static str) {
    match s.state {
        State::Downloading if s.forced && s.down_rate > 0 => ("Forced".into(), "downloading"),
        State::Downloading if s.peers == 0 && s.down_rate == 0 => ("Searching".into(), "warning"),
        State::Downloading if s.down_rate == 0 => ("Stalled".into(), "warning"),
        State::Downloading => ("Downloading".into(), "downloading"),
        State::Seeding => ("Seeding".into(), "seeding"),
        State::Queued => (queue_pos.map(|n| format!("Queued #{n}")).unwrap_or_else(|| "Queued".into()), "waiting"),
        State::Paused => ("Paused".into(), "waiting"),
        State::Checking if s.check_queued => ("Check queued".into(), "waiting"),
        State::Checking => (format!("Checking {:.0}%", s.check_progress * 100.0), "warning"),
        State::Metadata => ("Getting info".into(), "warning"),
        State::Error => ("Error".into(), "error"),
        State::Moving => ("Moving files".into(), "warning"),
    }
}

fn info_line(s: &Snapshot) -> String {
    match s.state {
        State::Metadata => format!("Asking peers for the file list · {}", plural(s.peers, "peer", "peers")),
        State::Checking => format!("Verifying data already on disk · {}", size(s.total)),
        State::Error => s.error.clone().unwrap_or_default(),
        State::Seeding => format!(
            "{} · uploaded {} · ratio {:.2} · {}",
            size(s.wanted.max(s.done)),
            size(s.uploaded),
            s.ratio(),
            plural(s.peers, "peer", "peers")
        ),
        _ => {
            let mut t = format!("{} of {} ({:.1}%)", size(s.done), size(s.wanted), s.progress() * 100.0);
            match s.state {
                State::Downloading => {
                    t.push_str(&format!(" · {} ({} seeding)", plural(s.peers, "peer", "peers"), s.seeds));
                    if let Some(e) = s.eta() {
                        t.push_str(&format!(" · {} left", duration(e)));
                    }
                }
                State::Queued => t.push_str(" · waiting for a download slot"),
                _ => {}
            }
            t
        }
    }
}

fn speed_text(s: &Snapshot) -> String {
    if matches!(s.state, State::Paused | State::Queued | State::Error) {
        return String::new();
    }
    let mut v = vec![];
    if s.down_rate > 0 {
        v.push(format!("↓ {}", rate(s.down_rate)));
    }
    if s.up_rate > 0 {
        v.push(format!("↑ {}", rate(s.up_rate)));
    }
    v.join("   ")
}

fn icon_for(s: &Snapshot) -> &'static str {
    if !s.has_metadata {
        return "content-loading-symbolic";
    }
    let ext = Path::new(&s.name).extension().map(|e| e.to_string_lossy().to_lowercase());
    match ext.as_deref() {
        Some("mkv" | "mp4" | "avi" | "webm" | "mov" | "m4v" | "ts" | "wmv" | "flv" | "mpg" | "mpeg") => "video-x-generic-symbolic",
        Some("mp3" | "flac" | "ogg" | "opus" | "wav" | "m4a" | "aac") => "audio-x-generic-symbolic",
        Some("iso" | "img" | "dmg") => "media-optical-symbolic",
        Some("zip" | "7z" | "rar" | "tar" | "gz" | "xz" | "zst" | "bz2" | "deb" | "rpm" | "appimage") => "package-x-generic-symbolic",
        Some("jpg" | "jpeg" | "png" | "gif" | "webp") => "image-x-generic-symbolic",
        Some("pdf" | "epub" | "txt" | "doc" | "docx" | "odt") => "x-office-document-symbolic",
        Some("exe" | "msi") => "application-x-executable-symbolic",
        Some(e) if e.len() <= 4 && e.chars().all(|c| c.is_ascii_alphabetic()) => "text-x-generic-symbolic",
        _ => "folder-symbolic",
    }
}

/// A speed that reads "0 B/s" rather than "-" when idle.
fn speed(b: u64) -> String {
    if b == 0 { "0 B/s".into() } else { rate(b) }
}

fn plural(n: usize, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

/// What a peer's avatar shows: initials of their name, else their address.
fn avatar_text(p: &crate::torrent::PeerSnap) -> String {
    if p.name.is_empty() { p.addr.clone() } else { p.name.clone() }
}

fn label(text: &str) -> gtk::Label {
    gtk::Label::builder().label(text).xalign(0.0).build()
}

fn hbox(spacing: i32) -> gtk::Box {
    gtk::Box::new(gtk::Orientation::Horizontal, spacing)
}

fn vbox(spacing: i32) -> gtk::Box {
    gtk::Box::new(gtk::Orientation::Vertical, spacing)
}

/// The content (file or folder) of a torrent on disk.
fn content_path(s: &Snapshot) -> PathBuf {
    s.save_dir.join(&s.name)
}

// ------------------------------------------------------------- a table

/// Rows of labels in a grid, reused between updates.
struct Table {
    grid: gtk::Grid,
    xalign: Vec<f32>,
    expand: Vec<bool>,
    rows: RefCell<Vec<Vec<gtk::Label>>>,
}

impl Table {
    fn new(cols: &[(&str, f32, bool)]) -> Table {
        let grid = gtk::Grid::builder()
            .column_spacing(20)
            .row_spacing(5)
            .margin_start(14)
            .margin_end(14)
            .margin_top(10)
            .margin_bottom(10)
            .build();
        for (c, (h, x, e)) in cols.iter().enumerate() {
            let l = label(h);
            l.set_xalign(*x);
            l.set_hexpand(*e);
            l.add_css_class("table-head");
            grid.attach(&l, c as i32, 0, 1, 1);
        }
        Table {
            grid,
            xalign: cols.iter().map(|c| c.1).collect(),
            expand: cols.iter().map(|c| c.2).collect(),
            rows: RefCell::new(vec![]),
        }
    }

    fn set(&self, data: &[Vec<String>]) {
        let mut rows = self.rows.borrow_mut();
        while rows.len() > data.len() {
            for l in rows.pop().unwrap() {
                self.grid.remove(&l);
            }
        }
        while rows.len() < data.len() {
            let r = rows.len() as i32 + 1;
            let labels: Vec<gtk::Label> = (0..self.xalign.len())
                .map(|c| {
                    let l = label("");
                    l.set_xalign(self.xalign[c]);
                    l.add_css_class("table-cell");
                    if self.expand[c] {
                        l.set_hexpand(true);
                        l.set_ellipsize(pango::EllipsizeMode::End);
                    }
                    self.grid.attach(&l, c as i32, r, 1, 1);
                    l
                })
                .collect();
            rows.push(labels);
        }
        for (r, row) in data.iter().enumerate() {
            for (c, text) in row.iter().enumerate() {
                rows[r][c].set_label(text);
            }
        }
    }
}

fn scrolled(child: &impl IsA<gtk::Widget>) -> gtk::ScrolledWindow {
    gtk::ScrolledWindow::builder().child(child).vexpand(true).hscrollbar_policy(gtk::PolicyType::Never).build()
}

// --------------------------------------------------------------- graphs

/// Speed samples, one a second, oldest first: (down, up).
type History = VecDeque<(u64, u64)>;
const HISTORY: usize = 300;
const DOWN_RGB: (f64, f64, f64) = (0.21, 0.52, 0.89);
const UP_RGB: (f64, f64, f64) = (0.18, 0.66, 0.42);

fn push_sample(h: &mut History, v: (u64, u64)) {
    h.push_back(v);
    while h.len() > HISTORY {
        h.pop_front();
    }
}

/// A round top for the graph's scale: 64 KiB/s, 96, 128, 192, 256...
fn nice_top(peak: u64) -> u64 {
    let mut t: u64 = 64 * 1024;
    loop {
        if t >= peak {
            return t;
        }
        if t * 3 / 2 >= peak {
            return t * 3 / 2;
        }
        t *= 2;
    }
}

/// Download and upload speed over the last five minutes.
struct Graph {
    root: gtk::Box,
    area: gtk::DrawingArea,
    data: Rc<RefCell<History>>,
    legend: gtk::Label,
}

impl Graph {
    fn new(height: i32) -> Graph {
        let data: Rc<RefCell<History>> = Rc::new(RefCell::new(VecDeque::new()));
        let area = gtk::DrawingArea::builder().content_height(height).hexpand(true).vexpand(true).build();
        let d = data.clone();
        area.set_draw_func(move |a, cr, w, h| {
            let fg = a.color();
            let (fr, fgr, fb) = (fg.red() as f64, fg.green() as f64, fg.blue() as f64);
            let (w, h) = (w as f64, h as f64);
            let data = d.borrow();
            let peak = data.iter().map(|p| p.0.max(p.1)).max().unwrap_or(0);
            let top = nice_top(peak);
            cr.set_line_width(1.0);
            cr.set_source_rgba(fr, fgr, fb, 0.10);
            for i in 1..4 {
                let y = (h * i as f64 / 4.0).floor() + 0.5;
                cr.move_to(0.0, y);
                cr.line_to(w, y);
            }
            let _ = cr.stroke();
            cr.set_source_rgba(fr, fgr, fb, 0.5);
            cr.select_font_face("Sans", gtk::cairo::FontSlant::Normal, gtk::cairo::FontWeight::Normal);
            cr.set_font_size(10.0);
            cr.move_to(6.0, 13.0);
            let _ = cr.show_text(&rate(top));
            cr.move_to(6.0, (h / 2.0).floor() + 12.0);
            let _ = cr.show_text(&rate(top / 2));
            if data.len() < 2 {
                return;
            }
            let step = w / (HISTORY - 1) as f64;
            let x0 = w - (data.len() - 1) as f64 * step;
            let y = |v: u64| h - 1.0 - (v as f64 / top as f64) * (h - 3.0);
            for (upload, (r, g, b)) in [(true, UP_RGB), (false, DOWN_RGB)] {
                let val = |p: &(u64, u64)| if upload { p.1 } else { p.0 };
                cr.move_to(x0, h);
                for (i, p) in data.iter().enumerate() {
                    cr.line_to(x0 + i as f64 * step, y(val(p)));
                }
                cr.line_to(w, h);
                cr.close_path();
                cr.set_source_rgba(r, g, b, 0.16);
                let _ = cr.fill();
                for (i, p) in data.iter().enumerate() {
                    let (px, py) = (x0 + i as f64 * step, y(val(p)));
                    if i == 0 { cr.move_to(px, py) } else { cr.line_to(px, py) }
                }
                cr.set_source_rgba(r, g, b, 0.95);
                cr.set_line_width(1.6);
                let _ = cr.stroke();
            }
        });
        let frame = gtk::Frame::new(None);
        frame.set_child(Some(&area));
        frame.add_css_class("graph");
        let legend = label("");
        legend.add_css_class("caption");
        legend.add_css_class("graph-legend");
        legend.set_wrap(true);
        let root = vbox(8);
        root.append(&frame);
        root.append(&legend);
        Graph { root, area, data, legend }
    }

    fn set(&self, h: Option<&History>) {
        let mut d = self.data.borrow_mut();
        d.clear();
        if let Some(h) = h {
            d.extend(h.iter().copied());
        }
        let now = d.back().copied().unwrap_or((0, 0));
        let n = d.len().max(1) as u64;
        let sum = d.iter().fold((0, 0), |a, p| (a.0 + p.0, a.1 + p.1));
        let peak = d.iter().fold((0, 0), |a, p| (a.0.max(p.0), a.1.max(p.1)));
        drop(d);
        self.legend.set_markup(&format!(
            "<span foreground=\"#3584e4\">●</span> Download {}   average {}, peak {}\n\
             <span foreground=\"#2ea86b\">●</span> Upload {}   average {}, peak {}\n\
             <span alpha=\"60%\">The last 5 minutes</span>",
            speed(now.0),
            speed(sum.0 / n),
            speed(peak.0),
            speed(now.1),
            speed(sum.1 / n),
            speed(peak.1)
        ));
        self.area.queue_draw();
    }
}

// -------------------------------------------------------------- details

const GENERAL_KEYS: [&str; 14] = [
    "Status", "Progress", "Speed", "Time left", "Downloaded", "Uploaded", "Ratio", "Peers", "Found via", "Pieces", "Save in",
    "Added", "Mode", "Info hash",
];

struct Details {
    root: gtk::Stack,
    name: gtk::Label,
    stack: adw::ViewStack,
    map: gtk::DrawingArea,
    map_data: Rc<RefCell<(Vec<f32>, bool)>>,
    general: Vec<gtk::Label>,
    peers: Table,
    peers_note: gtk::Label,
    trackers: Table,
    speed: Graph,
    files: Table,
    files_box: gtk::Box,
    file_checks: RefCell<Vec<gtk::CheckButton>>,
    files_shown: Cell<Option<(Hash, usize)>>,
    files_summary: gtk::Label,
    updating: Rc<Cell<bool>>,
    chat: ChatView,
}

/// The Chat tab: fasT peers on this torrent, the conversation, a line to write.
struct ChatView {
    page: adw::ViewStackPage,
    hint: gtk::Label,
    peers: gtk::ListBox,
    peers_sig: RefCell<String>,
    lines: gtk::Box,
    scroll: gtk::ScrolledWindow,
    /// Which torrent's chat is shown, and the last line shown.
    shown: Cell<(Option<Hash>, u64)>,
    entry: gtk::Entry,
    send: gtk::Button,
}

impl Details {
    fn new() -> Details {
        // General
        let map_data = Rc::new(RefCell::new((Vec::new(), false)));
        let map = gtk::DrawingArea::builder().content_height(14).hexpand(true).build();
        map.add_css_class("piece-map");
        map.set_overflow(gtk::Overflow::Hidden);
        map.set_tooltip_text(Some("Pieces: brighter means more of that part is downloaded"));
        let md = map_data.clone();
        map.set_draw_func(move |_, cr, w, h| {
            let (data, seeding) = &*md.borrow();
            let (w, h) = (w as f64, h as f64);
            cr.set_source_rgba(0.5, 0.5, 0.5, 0.18);
            cr.rectangle(0.0, 0.0, w, h);
            let _ = cr.fill();
            if data.is_empty() {
                return;
            }
            let (r, g, b) = if *seeding { (0.18, 0.66, 0.42) } else { (0.21, 0.52, 0.89) };
            let bw = w / data.len() as f64;
            for (i, &f) in data.iter().enumerate() {
                if f <= 0.0 {
                    continue;
                }
                cr.set_source_rgba(r, g, b, 0.3 + 0.7 * f as f64);
                cr.rectangle(i as f64 * bw, 0.0, bw + 0.6, h);
                let _ = cr.fill();
            }
        });
        let grid = gtk::Grid::builder().column_spacing(16).row_spacing(6).build();
        let mut general = vec![];
        let half = GENERAL_KEYS.len().div_ceil(2);
        for (i, k) in GENERAL_KEYS.iter().enumerate() {
            let (col, row) = if i < half { (0, i) } else { (2, i - half) };
            let key = label(k);
            key.add_css_class("detail-key");
            key.set_xalign(1.0);
            let value = label("");
            value.set_selectable(true);
            value.set_hexpand(true);
            value.set_ellipsize(pango::EllipsizeMode::Middle);
            value.set_focusable(false);
            grid.attach(&key, col, row as i32, 1, 1);
            grid.attach(&value, col + 1, row as i32, 1, 1);
            general.push(value);
        }
        let buttons = hbox(8);
        for (text, action) in [("Open Folder", "win.open-folder"), ("Copy Magnet Link", "win.copy-magnet"), ("Verify Data", "win.recheck")] {
            let b = gtk::Button::builder().label(text).action_name(action).build();
            buttons.append(&b);
        }
        let general_box = vbox(14);
        general_box.set_margin_start(14);
        general_box.set_margin_end(14);
        general_box.set_margin_top(12);
        general_box.set_margin_bottom(12);
        general_box.append(&map);
        general_box.append(&grid);
        general_box.append(&buttons);

        // Peers
        let peers = Table::new(&[
            ("Address", 0.0, false),
            ("Country", 0.0, false),
            ("Network", 0.0, true),
            ("Client", 0.0, true),
            ("Flags", 0.0, false),
            ("Has", 1.0, false),
            ("Down", 1.0, false),
            ("Up", 1.0, false),
            ("Downloaded", 1.0, false),
            ("Uploaded", 1.0, false),
        ]);
        let peers_note = label("");
        peers_note.add_css_class("dim-label");
        peers_note.add_css_class("caption");
        peers_note.set_margin_start(14);
        peers_note.set_margin_bottom(8);
        peers_note.set_wrap(true);
        let peers_box = vbox(0);
        peers_box.append(&peers.grid);
        peers_box.append(&peers_note);

        // Trackers
        let trackers = Table::new(&[
            ("Tracker", 0.0, true),
            ("Status", 0.0, true),
            ("Peers", 1.0, false),
            ("Seeds", 1.0, false),
            ("Leechers", 1.0, false),
            ("Next", 1.0, false),
        ]);

        let add_trackers = gtk::Button::builder()
            .child(&adw::ButtonContent::builder().icon_name("list-add-symbolic").label("Add Trackers…").build())
            .action_name("win.add-trackers")
            .build();
        add_trackers.add_css_class("flat");
        let trackers_hint = label("Trackers tell fasT about other peers.");
        trackers_hint.add_css_class("dim-label");
        trackers_hint.set_hexpand(true);
        let trackers_bar = hbox(6);
        trackers_bar.set_margin_start(14);
        trackers_bar.set_margin_end(8);
        trackers_bar.set_margin_top(6);
        trackers_bar.append(&trackers_hint);
        trackers_bar.append(&add_trackers);
        let trackers_box = vbox(0);
        trackers_box.append(&trackers_bar);
        trackers_box.append(&scrolled(&trackers.grid));

        // Speed
        let speed = Graph::new(120);
        speed.root.set_margin_start(14);
        speed.root.set_margin_end(14);
        speed.root.set_margin_top(12);
        speed.root.set_margin_bottom(12);

        // Files
        let files = Table::new(&[("", 0.0, false), ("File", 0.0, true), ("Size", 1.0, false), ("Done", 1.0, false)]);
        let files_summary = label("");
        files_summary.add_css_class("dim-label");
        files_summary.set_hexpand(true);
        let all = gtk::Button::builder().label("Select All").action_name("win.files-all").build();
        let none = gtk::Button::builder().label("Select None").action_name("win.files-none").build();
        all.add_css_class("flat");
        none.add_css_class("flat");
        let files_bar = hbox(6);
        files_bar.set_margin_start(14);
        files_bar.set_margin_end(8);
        files_bar.set_margin_top(6);
        files_bar.append(&files_summary);
        files_bar.append(&all);
        files_bar.append(&none);
        let files_box = vbox(0);
        files_box.append(&files_bar);
        files_box.append(&scrolled(&files.grid));

        // Chat
        let chat_hint = label("");
        chat_hint.add_css_class("dim-label");
        chat_hint.set_wrap(true);
        let chat_peers = gtk::ListBox::builder().selection_mode(gtk::SelectionMode::None).build();
        chat_peers.add_css_class("boxed-list");
        let chat_lines = vbox(6);
        chat_lines.set_margin_start(14);
        chat_lines.set_margin_end(14);
        chat_lines.set_margin_top(6);
        chat_lines.set_margin_bottom(6);
        chat_lines.set_valign(gtk::Align::End);
        let chat_scroll = scrolled(&chat_lines);
        chat_scroll.set_min_content_height(80);
        let chat_entry = gtk::Entry::builder()
            .placeholder_text("Write to everyone in this chat")
            .hexpand(true)
            .max_length(crate::chat::MAX_TEXT as i32)
            .build();
        let chat_send = gtk::Button::with_label("Send");
        chat_send.add_css_class("suggested-action");
        let chat_bar = hbox(6);
        chat_bar.append(&chat_entry);
        chat_bar.append(&chat_send);
        let chat_top = vbox(8);
        for w in [chat_top.upcast_ref::<gtk::Widget>(), chat_bar.upcast_ref()] {
            w.set_margin_start(14);
            w.set_margin_end(14);
        }
        chat_top.set_margin_top(10);
        chat_bar.set_margin_bottom(10);
        chat_top.append(&chat_hint);
        chat_top.append(&chat_peers);
        let chat_box = vbox(6);
        chat_box.append(&chat_top);
        chat_box.append(&chat_scroll);
        chat_box.append(&chat_bar);

        let stack = adw::ViewStack::new();
        stack.add_titled_with_icon(&scrolled(&general_box), Some("general"), "General", "dialog-information-symbolic");
        stack.add_titled_with_icon(&scrolled(&peers_box), Some("peers"), "Peers", "system-users-symbolic");
        stack.add_titled_with_icon(&files_box, Some("files"), "Files", "folder-documents-symbolic");
        stack.add_titled_with_icon(&trackers_box, Some("trackers"), "Trackers", "network-server-symbolic");
        stack.add_titled_with_icon(&scrolled(&speed.root), Some("speed"), "Speed", "power-profile-performance-symbolic");
        let chat_page = stack.add_titled_with_icon(&chat_box, Some("chat"), "Chat", "chat-message-new-symbolic");
        let switcher = adw::ViewSwitcher::builder().stack(&stack).policy(adw::ViewSwitcherPolicy::Wide).build();
        let name = label("");
        name.add_css_class("details-name");
        name.set_hexpand(true);
        name.set_ellipsize(pango::EllipsizeMode::Middle);
        let header = hbox(12);
        header.add_css_class("details-header");
        header.append(&name);
        header.append(&switcher);
        let detail = vbox(0);
        detail.append(&header);
        detail.append(&gtk::Separator::new(gtk::Orientation::Horizontal));
        detail.append(&stack);

        let none_page = adw::StatusPage::builder()
            .icon_name("dialog-information-symbolic")
            .title("No Torrent Selected")
            .description("Select a torrent to see its peers, files and trackers.")
            .build();
        none_page.add_css_class("compact");
        let root = gtk::Stack::new();
        root.add_named(&none_page, Some("none"));
        root.add_named(&detail, Some("torrent"));
        root.set_size_request(-1, 180);

        Details {
            root,
            name,
            stack,
            map,
            map_data,
            general,
            peers,
            peers_note,
            trackers,
            speed,
            files,
            files_box,
            file_checks: RefCell::new(vec![]),
            files_shown: Cell::new(None),
            files_summary,
            updating: Rc::new(Cell::new(false)),
            chat: ChatView {
                page: chat_page,
                hint: chat_hint,
                peers: chat_peers,
                peers_sig: RefCell::new(String::new()),
                lines: chat_lines,
                scroll: chat_scroll,
                shown: Cell::new((None, 0)),
                entry: chat_entry,
                send: chat_send,
            },
        }
    }

    fn show(&self, s: Option<&Snapshot>, session: &Arc<Session>) {
        let Some(s) = s else {
            self.root.set_visible_child_name("none");
            return;
        };
        self.root.set_visible_child_name("torrent");
        self.name.set_label(&s.name);
        let page = self.stack.visible_child_name().unwrap_or_default();
        match page.as_str() {
            "peers" => self.show_peers(s, session),
            "files" => self.show_files(s, session),
            "trackers" => self.show_trackers(s),
            "chat" => self.show_chat(s, session),
            _ => self.show_general(s),
        }
        // Point at the Chat tab when someone there wants an answer or wrote.
        let chats = session.chats();
        let waiting = chats.invites().iter().any(|i| i.torrent == s.info_hash);
        self.chat.page.set_needs_attention(page != "chat" && (waiting || chats.unread(s.info_hash) > 0));
    }

    fn show_chat(&self, s: &Snapshot, session: &Arc<Session>) {
        use crate::chat::{Kind, State};
        let c = &self.chat;
        let ih = s.info_hash;
        let chats = session.chats();
        let on = session.chat_enabled();
        let people: Vec<&crate::torrent::PeerSnap> =
            s.peer_list.iter().filter(|p| p.can_chat || p.chat != State::None).collect();

        // The fasT users here, each with what can be done next.
        let sig = format!("{on}{:?}", people.iter().map(|p| (p.key, p.chat, &p.who, &p.about, &p.client)).collect::<Vec<_>>());
        if *c.peers_sig.borrow() != sig {
            *c.peers_sig.borrow_mut() = sig;
            while let Some(row) = c.peers.first_child() {
                c.peers.remove(&row);
            }
            for p in &people {
                let row = hbox(8);
                row.set_margin_start(12);
                row.set_margin_end(8);
                row.set_margin_top(6);
                row.set_margin_bottom(6);
                let avatar = adw::Avatar::new(32, Some(&avatar_text(p)), !p.name.is_empty());
                let who = label(&p.who);
                who.add_css_class("heading");
                who.set_ellipsize(pango::EllipsizeMode::End);
                let client = label(&p.client);
                client.add_css_class("dim-label");
                client.add_css_class("caption");
                let names = hbox(8);
                names.append(&who);
                names.append(&client);
                let text = vbox(2);
                text.set_valign(gtk::Align::Center);
                text.append(&names);
                if !p.about.is_empty() {
                    let about = label(&p.about);
                    about.add_css_class("dim-label");
                    about.set_ellipsize(pango::EllipsizeMode::End);
                    about.set_max_width_chars(60);
                    text.append(&about);
                }
                let status = label(match p.chat {
                    State::None => "",
                    State::Asked => "Waiting for them to accept…",
                    State::Invited => "Wants to chat with you",
                    State::Open => "In the chat",
                });
                status.set_hexpand(true);
                status.set_xalign(1.0);
                status.add_css_class("dim-label");
                row.append(&avatar);
                row.append(&text);
                row.append(&status);
                let profile = gtk::Button::from_icon_name("avatar-default-symbolic");
                profile.add_css_class("flat");
                profile.set_valign(gtk::Align::Center);
                profile.set_tooltip_text(Some("Profile"));
                profile.set_action_name(Some("win.chat-profile"));
                profile.set_action_target_value(Some(&format!("{}:{}", hex(&ih), p.key).to_variant()));
                row.append(&profile);
                let button = |text: &str, class: Option<&str>, f: Box<dyn Fn()>| {
                    let b = gtk::Button::with_label(text);
                    b.set_valign(gtk::Align::Center);
                    if let Some(cl) = class {
                        b.add_css_class(cl);
                    }
                    b.connect_clicked(move |b| {
                        b.set_sensitive(false);
                        f();
                    });
                    b
                };
                let (key, sess) = (p.key, session.clone());
                match p.chat {
                    State::None if on => {
                        row.append(&button("Ask to Chat", None, Box::new(move || sess.chat_ask(&ih, key))));
                    }
                    State::Invited => {
                        let s2 = sess.clone();
                        row.append(&button("Decline", None, Box::new(move || s2.chat_answer(&ih, key, false))));
                        row.append(&button("Accept", Some("suggested-action"), Box::new(move || sess.chat_answer(&ih, key, true))));
                    }
                    State::Asked => row.append(&button("Cancel", None, Box::new(move || sess.chat_leave(&ih, key)))),
                    State::Open => row.append(&button("Leave", None, Box::new(move || sess.chat_leave(&ih, key)))),
                    State::None => {}
                }
                c.peers.append(&row);
            }
        }
        c.peers.set_visible(!people.is_empty());
        c.hint.set_label(if !on {
            "Chat is off. Turn it on in Preferences, Network, to talk with other fasT users on this torrent."
        } else if people.is_empty() {
            "No other fasT users are connected on this torrent right now. Chat works between fasT users, \
             and nobody can write to you until you accept them."
        } else {
            "Ask a fasT user to chat; nothing is sent until they accept. Your messages go to everyone \
             you are chatting with here. Chats aren't saved."
        });

        // New lines of the conversation.
        let (shown_for, mut last) = c.shown.get();
        if shown_for != Some(ih) {
            while let Some(w) = c.lines.first_child() {
                c.lines.remove(&w);
            }
            last = 0;
        }
        let new = chats.lines_after(ih, last);
        for l in &new {
            let line = hbox(8);
            let time = label(&l.time);
            time.add_css_class("dim-label");
            time.add_css_class("caption");
            time.set_valign(gtk::Align::Start);
            line.append(&time);
            if l.kind != Kind::Note {
                let who = label(&format!("{}:", l.who));
                who.add_css_class("heading");
                who.set_valign(gtk::Align::Start);
                if l.kind == Kind::Mine {
                    who.add_css_class("accent");
                }
                line.append(&who);
            }
            let text = label(&l.text);
            text.set_wrap(true);
            text.set_wrap_mode(pango::WrapMode::WordChar);
            text.set_selectable(true);
            text.set_hexpand(true);
            text.set_focusable(false);
            if l.kind == Kind::Note {
                text.add_css_class("dim-label");
            }
            line.append(&text);
            c.lines.append(&line);
            last = l.id;
        }
        c.shown.set((Some(ih), last));
        if !new.is_empty() {
            let scroll = c.scroll.clone();
            glib::idle_add_local_once(move || {
                let a = scroll.vadjustment();
                a.set_value(a.upper() - a.page_size());
            });
        }
        chats.mark_read(ih);

        let open = s.peer_list.iter().any(|p| p.chat == State::Open);
        c.entry.set_sensitive(open);
        c.send.set_sensitive(open);
        c.entry.set_placeholder_text(Some(if open { "Write to everyone in this chat" } else { "Nobody in the chat yet" }));
    }

    fn show_general(&self, s: &Snapshot) {
        let (status, _) = status_of(s, None);
        let status = match &s.error {
            Some(e) => format!("{status}: {e}"),
            None => status,
        };
        let mut progress = format!("{} of {} ({:.1}%)", size(s.done), size(s.wanted), s.progress() * 100.0);
        if s.has_metadata && s.wanted != s.total {
            progress.push_str(&format!(", {} in the whole torrent", size(s.total)));
        }
        let mut mode: Vec<String> = vec![];
        if s.forced {
            mode.push("force started".into());
        }
        if s.sequential {
            mode.push("sequential".into());
        }
        if s.private {
            mode.push("private (trackers only)".into());
        }
        if s.down_limit > 0 || s.up_limit > 0 {
            let show = |v: u64| if v == 0 { "∞".to_string() } else { rate(v) };
            mode.push(format!("own limit ↓ {} ↑ {}", show(s.down_limit), show(s.up_limit)));
        }
        if mode.is_empty() {
            mode.push("normal".into());
        }
        let values = [
            status,
            progress,
            format!("↓ {}   ↑ {}", speed(s.down_rate), speed(s.up_rate)),
            s.eta().map(duration).unwrap_or_else(|| "-".into()),
            size(s.downloaded),
            size(s.uploaded),
            format!("{:.2}", s.ratio()),
            format!("{} connected ({} seeds, {} came to us), {} known", s.peers, s.seeds, s.incoming, s.known_peers),
            format!("DHT {} · PEX {} · web seeds {}", s.dht_peers, s.pex_peers, s.web_seeds),
            if s.has_metadata {
                format!("{} of {} × {}", s.pieces_done, s.num_pieces, size(s.piece_length as u64))
            } else {
                "-".into()
            },
            s.save_dir.display().to_string(),
            if s.added > 0 { ago(s.added) } else { "-".into() },
            mode.join(", "),
            hex(&s.info_hash),
        ];
        for (l, v) in self.general.iter().zip(values) {
            if l.label() != v {
                l.set_label(&v);
            }
        }
        *self.map_data.borrow_mut() = (s.piece_map.clone(), s.state == State::Seeding);
        self.map.queue_draw();
    }

    fn show_peers(&self, s: &Snapshot, session: &Arc<Session>) {
        let mut peers = s.peer_list.clone();
        peers.sort_by_key(|p| std::cmp::Reverse(p.down_rate + p.up_rate));
        let geo = session.live().peer_info.then(|| session.geo());
        let rows: Vec<Vec<String>> = peers
            .iter()
            .map(|p| {
                let place = geo.as_ref().and_then(|g| g.lookup_addr(&p.addr));
                vec![
                    p.addr.clone(),
                    place.as_ref().map(|g| g.country_label()).unwrap_or_default(),
                    place.as_ref().map(|g| g.network.clone()).unwrap_or_default(),
                    p.client.clone(),
                    p.flags.clone(),
                    format!("{:.0}%", p.progress * 100.0),
                    if p.down_rate > 0 { rate(p.down_rate) } else { String::new() },
                    if p.up_rate > 0 { rate(p.up_rate) } else { String::new() },
                    size(p.downloaded),
                    size(p.uploaded),
                ]
            })
            .collect();
        self.peers.set(&rows);
        let source = match session.geo_status() {
            GeoStatus::Ready => " Country and network: IP data by DB-IP.com.".to_string(),
            GeoStatus::Loading => " Getting the country and network data (about 10 MB, once a month)…".to_string(),
            GeoStatus::Failed(e) => format!(" No country and network data yet: {e}. fasT tries again in a few hours."),
            GeoStatus::Off => String::new(),
        };
        self.peers_note.set_label(&format!(
            "{} connected, {} connecting. Flags: D downloading from them, U uploading to them, \
             d/u interested but choked, I they connected to us, E encrypted, P over uTP, F fasT protocol \
             (compressed, hash-checked blocks), L extra lanes to that fasT user, S snubbed.{source}",
            s.peers, s.connecting
        ));
    }

    fn show_trackers(&self, s: &Snapshot) {
        let opt = |v: Option<u32>| v.map(|n| n.to_string()).unwrap_or_else(|| "-".into());
        let rows: Vec<Vec<String>> = s
            .trackers
            .iter()
            .map(|t| {
                vec![
                    t.url.clone(),
                    t.status.clone(),
                    t.peers.to_string(),
                    opt(t.seeders),
                    opt(t.leechers),
                    t.next_in.map(duration).unwrap_or_default(),
                ]
            })
            .collect();
        self.trackers.set(&rows);
    }

    fn show_files(&self, s: &Snapshot, session: &Arc<Session>) {
        let key = (s.info_hash, s.files.len());
        let shown: Vec<&crate::torrent::FileSnap> = s.files.iter().take(3000).collect();
        if self.files_shown.get() != Some(key) {
            self.files_shown.set(Some(key));
            self.files.set(&[]);
            for c in self.file_checks.borrow_mut().drain(..) {
                self.files.grid.remove(&c);
            }
            self.files.set(&shown.iter().map(|_| vec![String::new(); 4]).collect::<Vec<_>>());
            let mut checks = self.file_checks.borrow_mut();
            for (i, f) in shown.iter().enumerate() {
                let check = gtk::CheckButton::builder().active(f.wanted).tooltip_text("Download this file").build();
                let (sess, ih, updating) = (session.clone(), s.info_hash, self.updating.clone());
                check.connect_toggled(move |c| {
                    if !updating.get() {
                        sess.set_file_wanted(&ih, i, c.is_active());
                    }
                });
                self.files.grid.attach(&check, 0, i as i32 + 1, 1, 1);
                checks.push(check);
            }
        }
        self.updating.set(true);
        for (c, f) in self.file_checks.borrow().iter().zip(&shown) {
            if c.is_active() != f.wanted {
                c.set_active(f.wanted);
            }
        }
        self.updating.set(false);
        let rows: Vec<Vec<String>> = shown
            .iter()
            .map(|f| {
                let pct = if f.size == 0 { 100.0 } else { f.done as f64 * 100.0 / f.size as f64 };
                // Multi-file paths start with the torrent's folder; it is in the title already.
                let prefix = format!("{}/", s.name);
                let path = f.path.strip_prefix(&prefix).unwrap_or(&f.path).to_string();
                vec![String::new(), path, size(f.size), format!("{pct:.0}%")]
            })
            .collect();
        self.files.set(&rows);
        let wanted = s.files.iter().filter(|f| f.wanted).count();
        let mut summary = format!("{} files, {} selected ({})", s.files.len(), wanted, size(s.wanted));
        if s.files.len() > shown.len() {
            summary.push_str(&format!("; showing the first {}", shown.len()));
        }
        if s.files.is_empty() {
            summary = "The file list arrives with the torrent's info.".into();
        }
        self.files_summary.set_label(&summary);
        self.files_box.set_sensitive(!s.files.is_empty());
    }
}

// ------------------------------------------------------------ the window

fn window_state_path() -> PathBuf {
    session::data_dir().join("window")
}

/// Width, height, maximized, list/details split, and the details tab.
fn load_window_state() -> Option<(i32, i32, bool, i32, Option<String>)> {
    let text = std::fs::read_to_string(window_state_path()).ok()?;
    let v: Vec<i32> = text.split_whitespace().filter_map(|x| x.parse().ok()).collect();
    let tab = text.split_whitespace().nth(4).map(str::to_string);
    match v[..] {
        [w, h, m, p] if w >= 380 && h >= 320 && p > 0 => Some((w, h, m == 1, p, tab)),
        _ => None,
    }
}

fn save_window_state(w: i32, h: i32, maximized: bool, pane: i32, tab: &str) {
    let _ = std::fs::create_dir_all(session::data_dir());
    let _ = std::fs::write(window_state_path(), format!("{w} {h} {} {pane} {tab}\n", maximized as i32));
}

struct RowW {
    row: gtk::ListBoxRow,
    icon: gtk::Image,
    name: gtk::Label,
    status: gtk::Label,
    progress: gtk::ProgressBar,
    info: gtk::Label,
    speed: gtk::Label,
    pause: gtk::Button,
    class: Cell<&'static str>,
}

struct Ui {
    session: Arc<Session>,
    rt: tokio::runtime::Handle,
    window: adw::ApplicationWindow,
    toasts: adw::ToastOverlay,
    title: adw::WindowTitle,
    list: gtk::ListBox,
    list_stack: gtk::Stack,
    counts: Vec<gtk::Label>,
    search: gtk::SearchEntry,
    search_bar: gtk::SearchBar,
    status_left: gtk::Label,
    limits_button: gtk::MenuButton,
    down_spin: gtk::SpinButton,
    up_spin: gtk::SpinButton,
    preset_buttons: Vec<gtk::ToggleButton>,
    preset_hint: gtk::Label,
    alt_switch: gtk::Switch,
    alt_hint: gtk::Label,
    popover: gtk::PopoverMenu,
    paned: gtk::Paned,
    details: Details,
    /// Speed over the last minutes, per torrent and in total.
    history: RefCell<HashMap<Hash, History>>,
    total_history: RefCell<History>,
    stats_view: RefCell<Option<StatsView>>,
    told_hidden: Cell<bool>,
    rows: RefCell<HashMap<Hash, RowW>>,
    order: RefCell<Vec<Hash>>,
    snaps: RefCell<HashMap<String, Arc<Snapshot>>>,
    filter: Cell<Filter>,
    loaded: Cell<bool>,
    reordering: Cell<bool>,
    syncing: Cell<bool>,
    last_state: RefCell<HashMap<Hash, State>>,
    offered: RefCell<String>,
    pending_select: RefCell<Vec<Hash>>,
    /// Chat requests already announced with a toast.
    chat_announced: RefCell<HashSet<(Hash, u64)>>,
    /// A new version is out, or installed and waiting for a restart.
    update_bar: gtk::Revealer,
    update_text: gtk::Label,
    update_link: gtk::LinkButton,
    update_restart: gtk::Button,
    update_seen: RefCell<Option<update::Status>>,
}

/// Run the window until it closes.
/// `hidden`: start with the window closed (login autostart).
pub fn run(session: Arc<Session>, rt: tokio::runtime::Handle, errors: Vec<String>, hidden: bool) -> glib::ExitCode {
    let _guard = rt.enter();
    session.start_geo(&rt);
    session.start_chat();
    session.updater.start(&rt);
    let app = adw::Application::builder().application_id(APP_ID).flags(gio::ApplicationFlags::NON_UNIQUE).build();
    app.connect_startup(|_| style());
    let errors = RefCell::new(errors);
    app.connect_activate(move |app| {
        if let Some(w) = app.active_window() {
            w.present();
            return;
        }
        let ui = Ui::build(app, session.clone(), rt.clone());
        for e in errors.take() {
            ui.toast(&e);
        }
        if !hidden {
            ui.window.present();
        }
    });
    app.set_accels_for_action("win.add", &["<Primary>o", "<Primary>n"]);
    app.set_accels_for_action("win.search", &["<Primary>f"]);
    app.set_accels_for_action("win.preferences", &["<Primary>comma"]);
    app.set_accels_for_action("win.toggle-pause", &["<Primary>p"]);
    app.set_accels_for_action("win.quit", &["<Primary>q"]);
    app.set_accels_for_action("win.close", &["<Primary>w"]);
    app.set_accels_for_action("win.create", &["<Primary><Shift>n"]);
    app.set_accels_for_action("win.statistics", &["<Primary>i"]);
    app.run_with_args::<&str>(&[])
}

const ICON_SVG: &[u8] = include_bytes!("../data/app.fast.Fast.svg");

fn style() {
    let provider = gtk::CssProvider::new();
    provider.load_from_string(CSS);
    if let Some(d) = gdk::Display::default() {
        gtk::style_context_add_provider_for_display(&d, &provider, gtk::STYLE_PROVIDER_PRIORITY_APPLICATION);
        // The app icon ships inside the program, so it shows even when it
        // was never installed into the icon theme.
        let dir = glib::user_cache_dir().join("fast/icons");
        let file = dir.join(format!("{APP_ID}.svg"));
        if std::fs::read(&file).ok().as_deref() != Some(ICON_SVG) {
            let _ = std::fs::create_dir_all(&dir);
            let _ = std::fs::write(&file, ICON_SVG);
        }
        gtk::IconTheme::for_display(&d).add_search_path(&dir);
    }
    // Follow a dark desktop theme even without the settings portal.
    let sm = adw::StyleManager::default();
    if !sm.system_supports_color_schemes() {
        let dark = gtk::Settings::default()
            .and_then(|s| s.gtk_theme_name())
            .is_some_and(|n| n.to_lowercase().contains("dark"));
        if dark {
            sm.set_color_scheme(adw::ColorScheme::PreferDark);
        }
    }
}

impl Ui {
    fn build(app: &adw::Application, session: Arc<Session>, rt: tokio::runtime::Handle) -> Rc<Ui> {
        gtk::Window::set_default_icon_name(APP_ID);
        let window = adw::ApplicationWindow::builder()
            .application(app)
            .title("fasT")
            .default_width(1120)
            .default_height(760)
            .width_request(380)
            .height_request(320)
            .build();

        // Header bar
        let title = adw::WindowTitle::new("fasT", "");
        let header = adw::HeaderBar::new();
        header.set_title_widget(Some(&title));
        let add_btn = gtk::Button::builder()
            .child(&adw::ButtonContent::builder().icon_name("list-add-symbolic").label("Add").build())
            .action_name("win.add")
            .tooltip_text("Add a torrent file or magnet link (Ctrl+O)")
            .build();
        add_btn.add_css_class("suggested-action");
        header.pack_start(&add_btn);
        let sidebar_btn = gtk::ToggleButton::builder().icon_name("sidebar-show-symbolic").tooltip_text("Show Sidebar").build();
        header.pack_start(&sidebar_btn);

        let menu = gio::Menu::new();
        let all = gio::Menu::new();
        all.append(Some("Pause All"), Some("win.pause-all"));
        all.append(Some("Resume All"), Some("win.resume-all"));
        menu.append_section(None, &all);
        let tools = gio::Menu::new();
        tools.append(Some("Create Torrent…"), Some("win.create"));
        tools.append(Some("Statistics"), Some("win.statistics"));
        menu.append_section(None, &tools);
        let app_section = gio::Menu::new();
        app_section.append(Some("Preferences"), Some("win.preferences"));
        app_section.append(Some("About fasT"), Some("win.about"));
        app_section.append(Some("Quit"), Some("win.quit"));
        menu.append_section(None, &app_section);
        let menu_btn = gtk::MenuButton::builder()
            .icon_name("open-menu-symbolic")
            .menu_model(&menu)
            .primary(true)
            .tooltip_text("Main Menu")
            .build();
        header.pack_end(&menu_btn);
        let search_btn = gtk::ToggleButton::builder().icon_name("system-search-symbolic").tooltip_text("Search (Ctrl+F)").build();
        header.pack_end(&search_btn);

        let search = gtk::SearchEntry::builder().placeholder_text("Search torrents").hexpand(true).build();
        let search_bar = gtk::SearchBar::builder()
            .child(&adw::Clamp::builder().maximum_size(520).child(&search).build())
            .build();
        search_bar.connect_entry(&search);
        search_bar.set_key_capture_widget(Some(&window));
        search_btn.bind_property("active", &search_bar, "search-mode-enabled").bidirectional().sync_create().build();

        // Sidebar
        let sidebar = gtk::ListBox::new();
        sidebar.add_css_class("navigation-sidebar");
        let mut counts = vec![];
        for (_, name, icon) in FILTERS {
            let b = hbox(10);
            b.set_margin_top(2);
            b.set_margin_bottom(2);
            b.append(&gtk::Image::from_icon_name(icon));
            let l = label(name);
            l.set_hexpand(true);
            b.append(&l);
            let c = label("");
            c.add_css_class("sidebar-count");
            b.append(&c);
            sidebar.append(&b);
            counts.push(c);
        }
        sidebar.select_row(sidebar.row_at_index(0).as_ref());
        let sidebar_scroll = gtk::ScrolledWindow::builder().child(&sidebar).hscrollbar_policy(gtk::PolicyType::Never).build();

        // Torrent list
        let list = gtk::ListBox::new();
        list.set_selection_mode(gtk::SelectionMode::Multiple);
        list.set_show_separators(true);
        list.set_activate_on_single_click(false);
        let empty_btn = gtk::Button::builder().label("Add Torrent").halign(gtk::Align::Center).action_name("win.add").build();
        empty_btn.add_css_class("suggested-action");
        empty_btn.add_css_class("pill");
        let empty = adw::StatusPage::builder()
            .icon_name(APP_ID)
            .title("No Torrents")
            .description("Add a .torrent file or a magnet link, or drop one onto this window.\nMagnet links you click in the browser open here too.")
            .child(&empty_btn)
            .build();
        let no_match = adw::StatusPage::builder().icon_name("system-search-symbolic").title("Nothing Here").description("No torrents match.").build();
        let list_stack = gtk::Stack::new();
        list_stack.add_named(&empty, Some("empty"));
        list_stack.add_named(&scrolled(&list), Some("list"));
        list_stack.add_named(&no_match, Some("nomatch"));
        list_stack.set_vexpand(true);

        let details = Details::new();
        let paned = gtk::Paned::new(gtk::Orientation::Vertical);
        paned.set_start_child(Some(&list_stack));
        paned.set_end_child(Some(&details.root));
        paned.set_resize_end_child(false);
        paned.set_shrink_end_child(false);
        paned.set_shrink_start_child(false);
        paned.set_position(440);

        let split = adw::OverlaySplitView::new();
        split.set_sidebar(Some(&sidebar_scroll));
        split.set_content(Some(&paned));
        split.set_min_sidebar_width(170.0);
        split.set_max_sidebar_width(220.0);
        sidebar_btn.bind_property("active", &split, "show-sidebar").bidirectional().sync_create().build();
        split.set_show_sidebar(true);

        // Status bar with the speed limit popover
        let status_left = label("");
        status_left.set_hexpand(true);
        status_left.set_ellipsize(pango::EllipsizeMode::End);
        status_left.add_css_class("dim-label");
        let down_spin = gtk::SpinButton::with_range(0.0, 10_000_000.0, 100.0);
        let up_spin = gtk::SpinButton::with_range(0.0, 10_000_000.0, 100.0);
        let pop = gtk::Grid::builder()
            .row_spacing(8)
            .column_spacing(12)
            .margin_start(6)
            .margin_end(6)
            .margin_top(6)
            .margin_bottom(6)
            .build();
        let heading = label("Speed preset");
        heading.add_css_class("heading");
        pop.attach(&heading, 0, 0, 2, 1);
        let preset_box = hbox(0);
        preset_box.add_css_class("linked");
        let mut preset_buttons: Vec<gtk::ToggleButton> = vec![];
        for p in Preset::ALL {
            let b = gtk::ToggleButton::with_label(p.title());
            b.set_tooltip_text(Some(p.description()));
            b.set_hexpand(true);
            if let Some(first) = preset_buttons.first() {
                b.set_group(Some(first));
            }
            preset_box.append(&b);
            preset_buttons.push(b);
        }
        pop.attach(&preset_box, 0, 1, 2, 1);
        let preset_hint = label("");
        preset_hint.add_css_class("dim-label");
        preset_hint.add_css_class("caption");
        preset_hint.set_wrap(true);
        preset_hint.set_max_width_chars(46);
        pop.attach(&preset_hint, 0, 2, 2, 1);
        pop.attach(&gtk::Separator::new(gtk::Orientation::Horizontal), 0, 3, 2, 1);
        let heading = label("Speed limits");
        heading.add_css_class("heading");
        pop.attach(&heading, 0, 4, 2, 1);
        pop.attach(&label("Download (KiB/s)"), 0, 5, 1, 1);
        pop.attach(&down_spin, 1, 5, 1, 1);
        pop.attach(&label("Upload (KiB/s)"), 0, 6, 1, 1);
        pop.attach(&up_spin, 1, 6, 1, 1);
        let hint = label("0 means no limit. Changing them switches to Custom.");
        hint.add_css_class("dim-label");
        hint.add_css_class("caption");
        pop.attach(&hint, 0, 7, 2, 1);
        pop.attach(&gtk::Separator::new(gtk::Orientation::Horizontal), 0, 8, 2, 1);
        let alt_title = label("Alternative limits");
        alt_title.add_css_class("heading");
        let alt_switch = gtk::Switch::builder().halign(gtk::Align::End).valign(gtk::Align::Center).build();
        pop.attach(&alt_title, 0, 9, 1, 1);
        pop.attach(&alt_switch, 1, 9, 1, 1);
        let alt_hint = label("");
        alt_hint.add_css_class("dim-label");
        alt_hint.add_css_class("caption");
        alt_hint.set_wrap(true);
        alt_hint.set_max_width_chars(46);
        pop.attach(&alt_hint, 0, 10, 2, 1);
        let limits_popover = gtk::Popover::builder().child(&pop).build();
        let limits_button = gtk::MenuButton::builder()
            .popover(&limits_popover)
            .label("No speed limits")
            .direction(gtk::ArrowType::Up)
            .build();
        limits_button.add_css_class("flat");
        let statusbar = hbox(12);
        statusbar.add_css_class("statusbar");
        statusbar.append(&status_left);
        statusbar.append(&limits_button);

        // Update bar, under the header bar.
        let update_text = label("");
        update_text.set_hexpand(true);
        update_text.set_wrap(true);
        let update_link = gtk::LinkButton::with_label(&update::notes_url(update::Version::running()), "What's New");
        update_link.set_valign(gtk::Align::Center);
        let update_restart = gtk::Button::builder().label("Restart").valign(gtk::Align::Center).build();
        update_restart.add_css_class("suggested-action");
        let update_hide = gtk::Button::builder().icon_name("window-close-symbolic").valign(gtk::Align::Center).tooltip_text("Hide").build();
        update_hide.add_css_class("flat");
        let bar = hbox(10);
        bar.add_css_class("update-bar");
        bar.append(&gtk::Image::from_icon_name("software-update-available-symbolic"));
        bar.append(&update_text);
        bar.append(&update_link);
        bar.append(&update_restart);
        bar.append(&update_hide);
        let update_bar = gtk::Revealer::builder().child(&bar).transition_type(gtk::RevealerTransitionType::SlideDown).build();

        let toolbar = adw::ToolbarView::new();
        toolbar.add_top_bar(&header);
        toolbar.add_top_bar(&update_bar);
        toolbar.add_top_bar(&search_bar);
        toolbar.set_content(Some(&split));
        toolbar.add_bottom_bar(&statusbar);
        let toasts = adw::ToastOverlay::new();
        toasts.set_child(Some(&toolbar));
        window.set_content(Some(&toasts));

        // Right-click menu
        let ctx = gio::Menu::new();
        let a = gio::Menu::new();
        a.append(Some("Pause or Resume"), Some("win.toggle-pause"));
        a.append(Some("Force Start"), Some("win.force"));
        a.append(Some("Download in Order"), Some("win.sequential"));
        ctx.append_section(None, &a);
        let q = gio::Menu::new();
        q.append(Some("Move Up"), Some("win.queue-up"));
        q.append(Some("Move Down"), Some("win.queue-down"));
        q.append(Some("Move to Top"), Some("win.queue-top"));
        q.append(Some("Move to Bottom"), Some("win.queue-bottom"));
        ctx.append_section(None, &q);
        let f = gio::Menu::new();
        f.append(Some("Open"), Some("win.open"));
        f.append(Some("Open Folder"), Some("win.open-folder"));
        f.append(Some("Copy Magnet Link"), Some("win.copy-magnet"));
        f.append(Some("Verify Data"), Some("win.recheck"));
        ctx.append_section(None, &f);
        let m = gio::Menu::new();
        m.append(Some("Move To…"), Some("win.move"));
        m.append(Some("Speed Limit…"), Some("win.torrent-limits"));
        m.append(Some("Add Trackers…"), Some("win.add-trackers"));
        ctx.append_section(None, &m);
        let r = gio::Menu::new();
        r.append(Some("Remove…"), Some("win.remove"));
        r.append(Some("Remove and Delete Files…"), Some("win.remove-delete"));
        ctx.append_section(None, &r);
        let popover = gtk::PopoverMenu::from_model(Some(&ctx));
        popover.set_parent(&list);
        popover.set_has_arrow(false);
        popover.set_halign(gtk::Align::Start);

        if let Some((w, h, max, pos, tab)) = load_window_state() {
            window.set_default_size(w, h);
            if max {
                window.maximize();
            }
            paned.set_position(pos);
            if let Some(tab) = tab.filter(|t| details.stack.child_by_name(t).is_some()) {
                details.stack.set_visible_child_name(&tab);
            }
        }
        let config = Config::load();
        window.set_hide_on_close(config.background);
        let ui = Rc::new(Ui {
            session,
            rt,
            window,
            toasts,
            title,
            list,
            list_stack,
            counts,
            search,
            search_bar,
            status_left,
            limits_button,
            down_spin,
            up_spin,
            preset_buttons,
            preset_hint,
            alt_switch,
            alt_hint,
            popover,
            paned,
            details,
            history: RefCell::new(HashMap::new()),
            total_history: RefCell::new(VecDeque::new()),
            stats_view: RefCell::new(None),
            told_hidden: Cell::new(false),
            rows: RefCell::new(HashMap::new()),
            order: RefCell::new(vec![]),
            snaps: RefCell::new(HashMap::new()),
            filter: Cell::new(Filter::All),
            loaded: Cell::new(false),
            reordering: Cell::new(false),
            syncing: Cell::new(false),
            last_state: RefCell::new(HashMap::new()),
            offered: RefCell::new(String::new()),
            pending_select: RefCell::new(vec![]),
            chat_announced: RefCell::new(HashSet::new()),
            update_bar,
            update_text,
            update_link,
            update_restart,
            update_seen: RefCell::new(None),
        });
        let u = ui.clone();
        ui.update_restart.connect_clicked(move |_| u.restart_for_update());
        let u = ui.clone();
        update_hide.connect_clicked(move |_| u.update_bar.set_reveal_child(false));
        let u = ui.clone();
        ui.window.connect_close_request(move |w| {
            u.save_state();
            if w.hides_on_close() && !u.told_hidden.replace(true) {
                crate::notify(
                    "fasT is still running",
                    "Downloads and seeding go on in the background. Open fasT again to see the window, or quit it from its main menu.",
                );
            }
            glib::Propagation::Proceed
        });
        let u = ui.clone();
        limits_popover.connect_show(move |_| u.sync_limits());
        ui.connect(&sidebar);
        ui.actions();
        ui.wire_chat();
        ui.sync_limits();
        ui.refresh();
        let tick = ui.clone();
        glib::timeout_add_local(Duration::from_millis(1000), move || {
            tick.refresh();
            glib::ControlFlow::Continue
        });
        ui
    }

    fn connect(self: &Rc<Self>, sidebar: &gtk::ListBox) {
        let ui = self.clone();
        sidebar.connect_row_selected(move |_, row| {
            if let Some(row) = row {
                ui.filter.set(FILTERS[row.index().max(0) as usize].0);
                ui.list.invalidate_filter();
                ui.update_stack();
            }
        });
        let ui = self.clone();
        self.search.connect_search_changed(move |_| {
            ui.list.invalidate_filter();
            ui.update_stack();
        });
        let ui = self.clone();
        self.list.set_filter_func(move |row| ui.visible(row));
        let ui = self.clone();
        self.list.connect_selected_rows_changed(move |_| {
            if !ui.reordering.get() {
                ui.on_selection();
            }
        });
        let ui = self.clone();
        self.list.connect_row_activated(move |_, row| {
            let snap = ui.snaps.borrow().get(row.widget_name().as_str()).cloned();
            if let Some(s) = snap {
                ui.open(&s, s.state != State::Seeding);
            }
        });

        // Right click: select the row under the pointer and show the menu.
        let click = gtk::GestureClick::new();
        click.set_button(gdk::BUTTON_SECONDARY);
        let ui = self.clone();
        click.connect_pressed(move |g, _, x, y| {
            if let Some(row) = ui.list.row_at_y(y as i32) {
                if !row.is_selected() {
                    ui.list.unselect_all();
                    ui.list.select_row(Some(&row));
                }
                ui.popover.set_pointing_to(Some(&gdk::Rectangle::new(x as i32, y as i32, 1, 1)));
                ui.popover.popup();
            }
            g.set_state(gtk::EventSequenceState::Claimed);
        });
        self.list.add_controller(click);

        // Keys on the list.
        let keys = gtk::EventControllerKey::new();
        keys.set_propagation_phase(gtk::PropagationPhase::Capture);
        let ui = self.clone();
        keys.connect_key_pressed(move |_, key, _, mods| {
            let action = match key {
                gdk::Key::Delete | gdk::Key::KP_Delete if mods.contains(gdk::ModifierType::SHIFT_MASK) => "remove-delete",
                gdk::Key::Delete | gdk::Key::KP_Delete => "remove",
                gdk::Key::space => "toggle-pause",
                gdk::Key::v | gdk::Key::V if mods.contains(gdk::ModifierType::CONTROL_MASK) => "paste",
                gdk::Key::a if mods.contains(gdk::ModifierType::CONTROL_MASK) => "select-all",
                _ => return glib::Propagation::Proceed,
            };
            WidgetExt::activate_action(&ui.window, &format!("win.{action}"), None).ok();
            glib::Propagation::Stop
        });
        self.list.add_controller(keys);

        // Drop .torrent files or magnet text anywhere on the window.
        let drop_target = gtk::DropTarget::new(glib::Type::INVALID, gdk::DragAction::COPY);
        drop_target.set_types(&[gdk::FileList::static_type(), glib::Type::STRING]);
        let ui = self.clone();
        drop_target.connect_drop(move |_, value, _, _| {
            if let Ok(files) = value.get::<gdk::FileList>() {
                for f in files.files() {
                    if let Some(p) = f.path() {
                        ui.add_text(&p.display().to_string(), None);
                    }
                }
                return true;
            }
            if let Ok(text) = value.get::<String>() {
                ui.add_text(&text, None);
                return true;
            }
            false
        });
        self.window.add_controller(drop_target);

        // Offer a magnet link that is on the clipboard when the window comes forward.
        let ui = self.clone();
        self.window.connect_is_active_notify(move |w| {
            if w.is_active() {
                ui.check_clipboard();
            }
        });

        let ui = self.clone();
        let limits_changed = move || {
            if ui.syncing.get() {
                return;
            }
            let (d, u) = (ui.down_spin.value() as u64 * 1024, ui.up_spin.value() as u64 * 1024);
            ui.session.set_limits(d, u);
            ui.sync_limits();
        };
        let l2 = limits_changed.clone();
        self.down_spin.connect_value_changed(move |_| limits_changed());
        self.up_spin.connect_value_changed(move |_| l2());
        for (b, p) in self.preset_buttons.iter().zip(Preset::ALL) {
            let ui = self.clone();
            b.connect_toggled(move |b| {
                if b.is_active() && !ui.syncing.get() {
                    ui.session.apply_preset(p);
                    ui.sync_limits();
                }
            });
        }
        let ui = self.clone();
        self.alt_switch.connect_active_notify(move |s| {
            if !ui.syncing.get() {
                ui.session.set_alt(s.is_active());
                ui.sync_limits();
            }
        });
        let ui = self.clone();
        self.details.stack.connect_visible_child_notify(move |_| ui.show_details());
    }

    fn save_state(&self) {
        let (width, height) = self.window.default_size();
        let tab = self.details.stack.visible_child_name().unwrap_or_default();
        save_window_state(width, height, self.window.is_maximized(), self.paned.position(), &tab);
    }

    fn act(self: &Rc<Self>, name: &str, f: impl Fn(&Rc<Ui>) + 'static) {
        let a = gio::SimpleAction::new(name, None);
        let ui = self.clone();
        a.connect_activate(move |_, _| f(&ui));
        self.window.add_action(&a);
    }

    fn toggle_act(self: &Rc<Self>, name: &str, f: impl Fn(&Rc<Ui>, bool) + 'static) {
        let a = gio::SimpleAction::new_stateful(name, None, &false.to_variant());
        let ui = self.clone();
        a.connect_activate(move |a, _| {
            let on = !a.state().and_then(|v| v.get::<bool>()).unwrap_or(false);
            a.set_state(&on.to_variant());
            f(&ui, on);
        });
        self.window.add_action(&a);
    }

    fn actions(self: &Rc<Self>) {
        self.act("add", |ui| ui.add_dialog());
        self.act("paste", |ui| ui.paste());
        self.act("select-all", |ui| ui.list.select_all());
        self.act("search", |ui| ui.search_bar.set_search_mode(!ui.search_bar.is_search_mode()));
        self.act("preferences", |ui| ui.preferences());
        self.act("about", |ui| {
            let about = adw::AboutDialog::builder()
                .application_name("fasT")
                .application_icon(APP_ID)
                .version(env!("CARGO_PKG_VERSION"))
                .comments("Smart, fast and secure BitTorrent, written from scratch in Rust.")
                .developer_name("codeminute")
                .developers(vec!["codeminute"])
                .copyright("© 2026 codeminute")
                .license_type(gtk::License::Gpl30)
                .website("https://fast.codeminute.dev")
                .issue_url("https://github.com/codeminute-the-dev/fast/issues")
                .build();
            about.add_legal_section(
                "Peer country and network data",
                Some("DB-IP.com"),
                gtk::License::Custom,
                Some("IP data by <a href=\"https://db-ip.com\">DB-IP</a>, licensed under <a href=\"https://creativecommons.org/licenses/by/4.0/\">CC BY 4.0</a>."),
            );
            about.present(Some(&ui.window));
        });
        self.act("quit", |ui| {
            ui.save_state();
            if let Some(app) = ui.window.application() {
                app.quit();
            }
        });
        self.act("close", |ui| ui.window.close());
        self.act("create", |ui| ui.create_dialog());
        self.act("statistics", |ui| ui.statistics());
        self.act("move", |ui| ui.move_dialog());
        self.act("torrent-limits", |ui| ui.torrent_limits_dialog());
        self.act("add-trackers", |ui| ui.add_trackers_dialog());
        self.act("toggle-pause", |ui| {
            let sel = ui.selected();
            let all_stopped = sel.iter().all(|s| matches!(s.state, State::Paused | State::Error));
            for s in &sel {
                if all_stopped { ui.session.resume(&s.info_hash) } else { ui.session.pause(&s.info_hash) }
            }
            ui.soon();
        });
        self.act("pause-all", |ui| {
            for s in ui.snaps.borrow().values() {
                ui.session.pause(&s.info_hash);
            }
            ui.soon();
        });
        self.act("resume-all", |ui| {
            for s in ui.snaps.borrow().values() {
                ui.session.resume(&s.info_hash);
            }
            ui.soon();
        });
        self.toggle_act("force", |ui, on| {
            for s in ui.selected() {
                ui.session.set_forced(&s.info_hash, on);
            }
            ui.soon();
        });
        self.toggle_act("sequential", |ui, on| {
            for s in ui.selected() {
                ui.session.set_sequential(&s.info_hash, on);
            }
            ui.soon();
        });
        for (name, by) in [("queue-up", -1), ("queue-down", 1), ("queue-top", i32::MIN), ("queue-bottom", i32::MAX)] {
            self.act(name, move |ui| {
                let mut sel = ui.selected();
                // Keep the selected torrents in their relative order.
                if by > 0 && by != i32::MIN {
                    sel.reverse();
                }
                if by == i32::MIN {
                    sel.reverse();
                }
                for s in sel {
                    ui.session.move_in_queue(&s.info_hash, by);
                }
                ui.refresh();
            });
        }
        self.act("recheck", |ui| {
            for s in ui.selected().iter().filter(|s| s.has_metadata) {
                ui.session.recheck(&s.info_hash);
            }
            ui.soon();
        });
        self.act("open", |ui| {
            if let Some(s) = ui.selected().first() {
                ui.open(s, false);
            }
        });
        self.act("open-folder", |ui| {
            if let Some(s) = ui.selected().first() {
                ui.open(s, true);
            }
        });
        self.act("copy-magnet", |ui| {
            let links: Vec<String> = ui.selected().iter().map(|s| s.magnet.clone()).collect();
            if !links.is_empty() {
                *ui.offered.borrow_mut() = links.join("\n");
                ui.window.clipboard().set_text(&links.join("\n"));
                ui.toast(if links.len() == 1 { "Magnet link copied" } else { "Magnet links copied" });
            }
        });
        self.act("remove", |ui| ui.confirm_remove(false));
        self.act("remove-delete", |ui| ui.confirm_remove(true));
        self.act("files-all", |ui| ui.set_all_files(true));
        self.act("files-none", |ui| ui.set_all_files(false));
    }

    fn set_all_files(&self, on: bool) {
        if let Some(s) = self.selected().first() {
            for i in 0..s.files.len() {
                self.session.set_file_wanted(&s.info_hash, i, on);
            }
        }
    }

    fn update_actions(&self) {
        let sel = self.selected();
        for name in [
            "toggle-pause", "force", "sequential", "queue-up", "queue-down", "queue-top", "queue-bottom", "recheck", "open",
            "open-folder", "copy-magnet", "remove", "remove-delete", "files-all", "files-none", "move", "torrent-limits",
            "add-trackers",
        ] {
            if let Some(a) = self.window.lookup_action(name).and_downcast::<gio::SimpleAction>() {
                a.set_enabled(!sel.is_empty());
            }
        }
        if let Some(first) = sel.first() {
            for (name, v) in [("force", first.forced), ("sequential", first.sequential)] {
                if let Some(a) = self.window.lookup_action(name).and_downcast::<gio::SimpleAction>() {
                    a.set_state(&v.to_variant());
                }
            }
        }
    }

    /// The chat entry, and a quick watch for chat news (requests, lines).
    fn wire_chat(self: &Rc<Self>) {
        let profile = gio::SimpleAction::new("chat-profile", Some(glib::VariantTy::STRING));
        let ui = self.clone();
        profile.connect_activate(move |_, arg| {
            let Some(arg) = arg.and_then(|v| v.get::<String>()) else { return };
            let Some((h, k)) = arg.split_once(':') else { return };
            let Ok(key) = k.parse::<crate::peer::PeerKey>() else { return };
            let snap = ui.snaps.borrow().get(h).cloned();
            if let Some(s) = snap {
                if let Some(p) = s.peer_list.iter().find(|p| p.key == key) {
                    ui.show_profile(s.info_hash, p.clone());
                }
            }
        });
        self.window.add_action(&profile);
        let send: Rc<dyn Fn()> = {
            let ui = self.clone();
            Rc::new(move || {
                let text = ui.details.chat.entry.text();
                if text.trim().is_empty() {
                    return;
                }
                if let Some(s) = ui.selected().first() {
                    ui.session.chat_say(&s.info_hash, &text);
                    ui.details.chat.entry.set_text("");
                }
            })
        };
        let f = send.clone();
        self.details.chat.entry.connect_activate(move |_| f());
        self.details.chat.send.connect_clicked(move |_| send());
        let ui = self.clone();
        let seen = Cell::new(u64::MAX);
        glib::timeout_add_local(Duration::from_millis(250), move || {
            let seq = ui.session.chats().seq();
            if seq != seen.replace(seq) {
                ui.chat_news();
            }
            glib::ControlFlow::Continue
        });
    }

    fn chat_news(self: &Rc<Self>) {
        let chats = self.session.chats();
        let invites = chats.invites();
        {
            let mut announced = self.chat_announced.borrow_mut();
            announced.retain(|k| invites.iter().any(|i| (i.torrent, i.peer) == *k));
            for inv in &invites {
                if !announced.insert((inv.torrent, inv.peer)) {
                    continue;
                }
                let text = format!("{} wants to chat about “{}”", inv.who, inv.torrent_name);
                let toast = adw::Toast::builder()
                    .title(glib::markup_escape_text(&text))
                    .button_label("See Who")
                    .timeout(20)
                    .build();
                let (ui, ih, key) = (self.clone(), inv.torrent, inv.peer);
                toast.connect_button_clicked(move |_| {
                    ui.open_chat(ih);
                    ui.profile_when_ready(ih, key);
                });
                self.toasts.add_toast(toast);
                if !self.window.is_active() && self.session.live().notify {
                    // Their name is their choice: no markup in the notification.
                    let body = glib::markup_escape_text(&format!("{text}. Open fasT to accept or decline."));
                    crate::notify("Chat request", &body);
                }
            }
        }
        // Fresh peer states for the buttons, without waiting for the next refresh.
        if self.window.is_visible() {
            *self.snaps.borrow_mut() = self.session.snapshots().into_iter().map(|s| (hex(&s.info_hash), s)).collect();
            self.show_details();
        }
    }

    /// Open a peer's profile once its torrent's details (peer list) are in.
    fn profile_when_ready(self: &Rc<Self>, ih: Hash, key: crate::peer::PeerKey) {
        let ui = self.clone();
        let tries = Cell::new(0);
        glib::timeout_add_local(Duration::from_millis(150), move || {
            let snap = ui.session.snapshots().into_iter().find(|s| s.info_hash == ih);
            if let Some(p) = snap.as_ref().and_then(|s| s.peer_list.iter().find(|p| p.key == key)) {
                ui.show_profile(ih, p.clone());
                return glib::ControlFlow::Break;
            }
            tries.set(tries.get() + 1);
            if tries.get() > 20 { glib::ControlFlow::Break } else { glib::ControlFlow::Continue }
        });
    }

    /// A fasT user's profile: what they say about themselves (sent with a
    /// chat request or a yes), and what fasT can see for itself.
    fn show_profile(self: &Rc<Self>, ih: Hash, p: crate::torrent::PeerSnap) {
        use crate::chat::State;
        let page = vbox(14);
        page.set_margin_start(18);
        page.set_margin_end(18);
        page.set_margin_top(6);
        page.set_margin_bottom(18);
        let avatar = adw::Avatar::new(80, Some(&avatar_text(&p)), !p.name.is_empty());
        avatar.set_halign(gtk::Align::Center);
        page.append(&avatar);
        let name = gtk::Label::new(Some(if p.name.is_empty() { "No name given" } else { &p.name }));
        name.add_css_class("title-2");
        name.set_wrap(true);
        page.append(&name);
        let about_text = if !p.about.is_empty() {
            p.about.clone()
        } else if matches!(p.chat, State::Invited | State::Open) {
            "They didn't write anything about themselves.".to_string()
        } else {
            "A name and a few words about them come with a chat request.".to_string()
        };
        let about = gtk::Label::new(Some(&about_text));
        about.set_wrap(true);
        about.set_wrap_mode(pango::WrapMode::WordChar);
        about.set_justify(gtk::Justification::Center);
        about.set_selectable(true);
        about.set_focusable(false);
        if p.about.is_empty() {
            about.add_css_class("dim-label");
        }
        page.append(&about);

        let g = adw::PreferencesGroup::builder()
            .title("What fasT Sees")
            .description("Checked by fasT itself, not written by them. The name and text above are theirs.")
            .build();
        let place = self.session.live().peer_info.then(|| self.session.geo()).and_then(|geo| geo.lookup_addr(&p.addr));
        let flags = &p.flags;
        let connection = format!(
            "{}, over {}, {}",
            if flags.contains('E') { "encrypted" } else { "not encrypted" },
            if flags.contains('P') { "uTP" } else { "TCP" },
            if flags.contains('I') { "they connected to you" } else { "you connected to them" },
        );
        let has = if p.progress >= 1.0 { "All of it (seeding)".to_string() } else { format!("{:.0}% of it (downloading)", p.progress * 100.0) };
        let mut rows = vec![("Address", p.addr.clone())];
        if let Some(pl) = &place {
            rows.push(("Country", pl.country_label()));
            rows.push(("Network", pl.network.clone()));
        }
        rows.extend([
            ("Client", p.client.clone()),
            ("Has of this torrent", has),
            ("Connected for", duration(p.connected_for)),
            ("You got from them", size(p.downloaded)),
            ("You sent them", size(p.uploaded)),
            ("Connection", connection),
        ]);
        for (k, v) in rows {
            let row = adw::ActionRow::builder().title(k).build();
            let l = label(&v);
            l.set_selectable(true);
            l.set_ellipsize(pango::EllipsizeMode::End);
            l.add_css_class("dim-label");
            row.add_suffix(&l);
            g.add(&row);
        }
        page.append(&g);

        let dlg = adw::Dialog::builder().title("Profile").content_width(440).build();
        let buttons = hbox(12);
        buttons.set_halign(gtk::Align::Center);
        let add = |text: &str, class: Option<&str>, f: Box<dyn Fn()>| {
            let b = gtk::Button::with_label(text);
            b.add_css_class("pill");
            if let Some(c) = class {
                b.add_css_class(c);
            }
            let d = dlg.clone();
            b.connect_clicked(move |_| {
                f();
                d.close();
            });
            buttons.append(&b);
        };
        let (s, key) = (self.session.clone(), p.key);
        match p.chat {
            State::Invited => {
                let s2 = s.clone();
                add("Decline", None, Box::new(move || s2.chat_answer(&ih, key, false)));
                add("Accept", Some("suggested-action"), Box::new(move || s.chat_answer(&ih, key, true)));
            }
            State::None if p.can_chat && self.session.chat_enabled() => {
                add("Ask to Chat", Some("suggested-action"), Box::new(move || s.chat_ask(&ih, key)));
            }
            State::Asked => add("Cancel Request", None, Box::new(move || s.chat_leave(&ih, key))),
            State::Open => add("Leave Chat", Some("destructive-action"), Box::new(move || s.chat_leave(&ih, key))),
            State::None => {}
        }
        if buttons.first_child().is_some() {
            page.append(&buttons);
        }
        let view = adw::ToolbarView::new();
        view.add_top_bar(&adw::HeaderBar::new());
        view.set_content(Some(&gtk::ScrolledWindow::builder().child(&page).propagate_natural_height(true).hscrollbar_policy(gtk::PolicyType::Never).build()));
        dlg.set_child(Some(&view));
        let ui = self.clone();
        dlg.connect_closed(move |_| ui.soon());
        dlg.present(Some(&self.window));
    }

    /// Show a torrent's Chat tab.
    fn open_chat(self: &Rc<Self>, ih: Hash) {
        self.window.present();
        if let Some(w) = self.rows.borrow().get(&ih) {
            self.list.unselect_all();
            self.list.select_row(Some(&w.row));
        }
        self.details.stack.set_visible_child_name("chat");
        self.show_details();
    }

    /// Shows what the updater found, once per change.
    fn update_news(&self) {
        let st = self.session.updater.status();
        if self.update_seen.borrow().as_ref() == Some(&st) {
            return;
        }
        *self.update_seen.borrow_mut() = Some(st.clone());
        match st {
            update::Status::Installed(v) => {
                self.update_text.set_label(&format!("fasT {v} is installed. Restart to use it."));
                self.update_link.set_label("What's New");
                self.update_link.set_uri(&update::notes_url(v));
                self.update_restart.set_visible(true);
                self.update_bar.set_reveal_child(true);
                if !self.window.is_visible() {
                    crate::notify(&format!("fasT {v} is installed"), "It runs after a restart: open fasT and click Restart, or quit fasT and start it again.");
                }
            }
            update::Status::Available { version, why } => {
                self.update_text.set_label(&match why {
                    None => format!("fasT {version} is out."),
                    Some(w) => format!("fasT {version} is out, but {w}."),
                });
                self.update_link.set_label("Download");
                self.update_link.set_uri(&update::notes_url(version));
                self.update_restart.set_visible(false);
                self.update_bar.set_reveal_child(true);
            }
            _ => self.update_bar.set_reveal_child(false),
        }
    }

    /// Quits as usual; main() then starts the new version.
    fn restart_for_update(&self) {
        self.session.updater.request_restart(!self.window.is_visible());
        self.save_state();
        if let Some(app) = self.window.application() {
            app.quit();
        }
    }

    /// The Updates setting's subtitle: what it does, and where things stand.
    fn update_summary(&self, mode: update::Mode) -> String {
        let what = match mode {
            update::Mode::Auto => "fasT asks GitHub once a day. A new version is checked (its SHA-256 and GitHub's build record) before it is installed, and runs after a restart.",
            update::Mode::Notify => "fasT asks GitHub once a day and tells you when a new version is out.",
            update::Mode::Off => "fasT never asks about new versions.",
        };
        let blocked = (mode == update::Mode::Auto).then(|| self.session.updater.blocked()).flatten().map(|w| format!("This copy only tells you: {w}."));
        let now = match self.session.updater.status() {
            update::Status::UpToDate => Some(format!("fasT {} is up to date.", env!("CARGO_PKG_VERSION"))),
            update::Status::Installing(v) => Some(format!("Installing fasT {v}...")),
            update::Status::Installed(v) => Some(format!("fasT {v} is installed; restart to use it.")),
            update::Status::Available { version, .. } => Some(format!("fasT {version} is out.")),
            update::Status::Failed(e) => Some(e),
            update::Status::Idle | update::Status::Checking => None,
        };
        [Some(what.to_string()), blocked, now].into_iter().flatten().collect::<Vec<_>>().join(" ")
    }

    fn toast(&self, text: &str) {
        self.toasts.add_toast(adw::Toast::new(&glib::markup_escape_text(text)));
    }

    /// Refresh shortly, so a click shows its effect without waiting a second.
    fn soon(self: &Rc<Self>) {
        let ui = self.clone();
        glib::timeout_add_local_once(Duration::from_millis(250), move || ui.refresh());
    }

    fn selected(&self) -> Vec<Arc<Snapshot>> {
        let snaps = self.snaps.borrow();
        self.list.selected_rows().iter().filter_map(|r| snaps.get(r.widget_name().as_str()).cloned()).collect()
    }

    fn visible(&self, row: &gtk::ListBoxRow) -> bool {
        let snaps = self.snaps.borrow();
        let Some(s) = snaps.get(row.widget_name().as_str()) else { return true };
        let q = self.search.text().to_lowercase();
        matches(self.filter.get(), s) && (q.is_empty() || s.name.to_lowercase().contains(q.trim()))
    }

    fn update_stack(&self) {
        let snaps = self.snaps.borrow();
        let page = if snaps.is_empty() {
            "empty"
        } else {
            let q = self.search.text().to_lowercase();
            let any = snaps.values().any(|s| matches(self.filter.get(), s) && (q.is_empty() || s.name.to_lowercase().contains(q.trim())));
            if any { "list" } else { "nomatch" }
        };
        if self.list_stack.visible_child_name().as_deref() != Some(page) {
            self.list_stack.set_visible_child_name(page);
        }
    }

    fn on_selection(self: &Rc<Self>) {
        let first = self.selected().first().cloned();
        self.session.set_detail(first.as_ref().map(|s| s.info_hash));
        self.show_details();
        self.update_actions();
    }

    fn show_details(&self) {
        let first = self.selected().first().cloned();
        self.details.show(first.as_deref(), &self.session);
        if let Some(s) = &first {
            if self.details.stack.visible_child_name().as_deref() == Some("speed") {
                self.details.speed.set(self.history.borrow().get(&s.info_hash));
            }
        }
    }

    fn new_row(self: &Rc<Self>, s: &Snapshot) -> RowW {
        let icon = gtk::Image::from_icon_name(icon_for(s));
        icon.set_pixel_size(32);
        icon.set_valign(gtk::Align::Center);
        icon.add_css_class("dim-label");
        let name = label(&s.name);
        name.add_css_class("torrent-name");
        name.set_hexpand(true);
        name.set_ellipsize(pango::EllipsizeMode::Middle);
        let status = gtk::Label::new(None);
        status.add_css_class("status-pill");
        status.set_valign(gtk::Align::Center);
        let top = hbox(8);
        top.append(&name);
        top.append(&status);
        let progress = gtk::ProgressBar::new();
        let info = label("");
        info.set_hexpand(true);
        info.set_ellipsize(pango::EllipsizeMode::End);
        info.add_css_class("dim-label");
        info.add_css_class("caption");
        let speed = label("");
        speed.add_css_class("speed");
        speed.add_css_class("caption");
        let bottom = hbox(12);
        bottom.append(&info);
        bottom.append(&speed);
        let mid = vbox(6);
        mid.set_hexpand(true);
        mid.append(&top);
        mid.append(&progress);
        mid.append(&bottom);
        let pause = gtk::Button::from_icon_name("media-playback-pause-symbolic");
        pause.add_css_class("flat");
        pause.add_css_class("circular");
        pause.set_valign(gtk::Align::Center);
        let ih = s.info_hash;
        let ui = self.clone();
        pause.connect_clicked(move |_| {
            let state = ui.snaps.borrow().get(&hex(&ih)).map(|s| s.state);
            match state {
                Some(State::Paused | State::Error) => ui.session.resume(&ih),
                Some(_) => ui.session.pause(&ih),
                None => {}
            }
            ui.soon();
        });
        let outer = hbox(12);
        outer.add_css_class("torrent-row");
        outer.append(&icon);
        outer.append(&mid);
        outer.append(&pause);
        let row = gtk::ListBoxRow::new();
        row.set_child(Some(&outer));
        row.set_widget_name(&hex(&s.info_hash));
        RowW { row, icon, name, status, progress, info, speed, pause, class: Cell::new("") }
    }

    fn update_row(w: &RowW, s: &Snapshot, queue_pos: Option<usize>) {
        if w.name.label() != s.name {
            w.name.set_label(&s.name);
        }
        w.icon.set_icon_name(Some(icon_for(s)));
        let (status, class) = status_of(s, queue_pos);
        w.status.set_label(&status);
        if w.class.get() != class {
            for c in STATE_CLASSES {
                w.status.remove_css_class(c);
                w.progress.remove_css_class(c);
            }
            w.status.add_css_class(class);
            w.progress.add_css_class(class);
            w.class.set(class);
        }
        let frac = match s.state {
            State::Checking => s.check_progress,
            State::Metadata => s.metadata_progress,
            _ => s.progress(),
        };
        if (w.progress.fraction() - frac).abs() > 0.0005 {
            w.progress.set_fraction(frac);
        }
        w.info.set_label(&info_line(s));
        if s.state == State::Error { w.info.add_css_class("error") } else { w.info.remove_css_class("error") }
        w.speed.set_label(&speed_text(s));
        let stopped = matches!(s.state, State::Paused | State::Error);
        w.pause.set_icon_name(if stopped { "media-playback-start-symbolic" } else { "media-playback-pause-symbolic" });
        w.pause.set_tooltip_text(Some(if stopped { "Resume" } else { "Pause" }));
    }

    fn refresh(self: &Rc<Self>) {
        let snaps = self.session.snapshots();
        {
            let mut hist = self.history.borrow_mut();
            let live: HashSet<Hash> = snaps.iter().map(|s| s.info_hash).collect();
            hist.retain(|h, _| live.contains(h));
            let mut total = (0, 0);
            for s in &snaps {
                push_sample(hist.entry(s.info_hash).or_default(), (s.down_rate, s.up_rate));
                total = (total.0 + s.down_rate, total.1 + s.up_rate);
            }
            push_sample(&mut self.total_history.borrow_mut(), total);
        }
        if self.session.raise.swap(false, Ordering::Relaxed) {
            self.window.present();
        }
        self.update_news();
        // Closed to the background: nothing to draw.
        if !self.window.is_visible() {
            return;
        }
        let order: Vec<Hash> = snaps.iter().map(|s| s.info_hash).collect();
        *self.snaps.borrow_mut() = snaps.iter().map(|s| (hex(&s.info_hash), s.clone())).collect();

        // Rows for torrents that went away, and for new ones.
        let gone: Vec<RowW> = {
            let mut rows = self.rows.borrow_mut();
            let keep: std::collections::HashSet<Hash> = order.iter().copied().collect();
            let dead: Vec<Hash> = rows.keys().filter(|h| !keep.contains(*h)).copied().collect();
            dead.into_iter().filter_map(|h| rows.remove(&h)).collect()
        };
        for w in gone {
            self.list.remove(&w.row);
        }
        let mut added = vec![];
        for s in &snaps {
            if !self.rows.borrow().contains_key(&s.info_hash) {
                let w = self.new_row(s);
                self.list.append(&w.row);
                self.rows.borrow_mut().insert(s.info_hash, w);
                added.push(s.clone());
            }
        }
        if self.loaded.get() {
            match added.len() {
                0 => {}
                1 => self.toast(&format!("Added “{}”", added[0].name)),
                n => self.toast(&format!("Added {n} torrents")),
            }
        }

        // Keep the list in queue order.
        if *self.order.borrow() != order {
            let rows_in_order: Vec<gtk::ListBoxRow> = {
                let rows = self.rows.borrow();
                order.iter().filter_map(|h| rows.get(h)).map(|w| w.row.clone()).collect()
            };
            let misplaced = rows_in_order.iter().enumerate().any(|(i, r)| r.index() != i as i32);
            if misplaced {
                let selected: Vec<String> = self.list.selected_rows().iter().map(|r| r.widget_name().to_string()).collect();
                self.reordering.set(true);
                for r in &rows_in_order {
                    self.list.remove(r);
                }
                for r in &rows_in_order {
                    self.list.append(r);
                }
                for r in &rows_in_order {
                    if selected.iter().any(|s| *s == r.widget_name()) {
                        self.list.select_row(Some(r));
                    }
                }
                self.reordering.set(false);
            }
            *self.order.borrow_mut() = order;
        }
        if !added.is_empty() && self.loaded.get() {
            *self.pending_select.borrow_mut() = added.iter().map(|s| s.info_hash).collect();
        }
        let pending: Vec<Hash> = self.pending_select.take();
        if !pending.is_empty() {
            self.list.unselect_all();
            let rows = self.rows.borrow();
            for h in &pending {
                if let Some(w) = rows.get(h) {
                    self.list.select_row(Some(&w.row));
                }
            }
        }

        let queue_pos: HashMap<Hash, usize> =
            snaps.iter().filter(|s| s.state == State::Queued).enumerate().map(|(n, s)| (s.info_hash, n + 1)).collect();
        {
            let rows = self.rows.borrow();
            for s in &snaps {
                if let Some(w) = rows.get(&s.info_hash) {
                    Ui::update_row(w, s, queue_pos.get(&s.info_hash).copied());
                }
            }
        }
        self.list.invalidate_filter();
        self.update_stack();
        self.details.root.set_visible(!snaps.is_empty());

        // Finished downloads.
        {
            let mut last = self.last_state.borrow_mut();
            for s in &snaps {
                let prev = last.insert(s.info_hash, s.state);
                if self.loaded.get() && s.state == State::Seeding && prev == Some(State::Downloading) {
                    let toast = adw::Toast::builder()
                        .title(glib::markup_escape_text(&format!("“{}” finished downloading", s.name)))
                        .button_label("Open")
                        .timeout(10)
                        .build();
                    let (ui, snap) = (self.clone(), s.clone());
                    toast.connect_button_clicked(move |_| ui.open(&snap, false));
                    self.toasts.add_toast(toast);
                }
            }
        }
        for m in std::mem::take(&mut *self.session.messages.lock().unwrap()) {
            self.toast(&m);
        }

        // Sidebar counts, title, status bar.
        for (i, (f, _, _)) in FILTERS.iter().enumerate() {
            let n = snaps.iter().filter(|s| matches(*f, s)).count();
            self.counts[i].set_label(&if n > 0 { n.to_string() } else { String::new() });
        }
        let (down, up): (u64, u64) = snaps.iter().fold((0, 0), |a, s| (a.0 + s.down_rate, a.1 + s.up_rate));
        self.title.set_subtitle(&format!("↓ {}   ↑ {}", speed(down), speed(up)));
        let mut parts = vec![];
        parts.push(match self.session.dht_nodes() {
            Some(n) => format!("DHT {n} nodes"),
            None => "DHT off".into(),
        });
        let port = self.session.port;
        match self.session.port_status() {
            Some((desc, true)) => {
                parts.push(format!("Port {port} open"));
                self.status_left.set_tooltip_text(Some(&desc));
            }
            Some((desc, false)) => {
                parts.push(format!("Port {port} not forwarded"));
                self.status_left.set_tooltip_text(Some(&desc));
            }
            None => parts.push(format!("Port {port}")),
        }
        let (conns, max) = self.session.connections();
        parts.push(format!("{conns} of {max} connections"));
        if let Some(free) = crate::storage::free_space(&self.session.live().download_dir) {
            parts.push(format!("{} free", size(free)));
        }
        self.status_left.set_label(&parts.join("  ·  "));

        self.show_details();
        self.update_actions();
        self.update_limits_label();
        self.update_stats();
        self.loaded.set(true);
    }

    /// Put the speed popover's controls in line with the session.
    fn sync_limits(&self) {
        let (d, u) = self.session.limits();
        let preset = self.session.preset();
        self.syncing.set(true);
        for (spin, v) in [(&self.down_spin, d), (&self.up_spin, u)] {
            if (spin.value() - (v / 1024) as f64).abs() > 0.5 {
                spin.set_value((v / 1024) as f64);
            }
        }
        for (b, p) in self.preset_buttons.iter().zip(Preset::ALL) {
            if b.is_active() != (p == preset) {
                b.set_active(p == preset);
            }
        }
        self.alt_switch.set_active(self.session.alt());
        self.syncing.set(false);
        self.update_limits_label();
    }

    fn preset_text(&self) -> String {
        let p = self.session.preset();
        let (conns, peers, slots) = self.session.tuning_now();
        let active = self.session.live().max_active_downloads;
        let now = format!(
            "{} at once, {conns} connections ({peers} per torrent), {slots} upload slots per torrent",
            plural(active, "download", "downloads")
        );
        match p {
            Preset::Custom => format!("Custom: your own settings. {now}."),
            Preset::Automatic => format!("{}. Right now: {now}.", p.description()),
            _ => format!("{}. {now}.", p.description()),
        }
    }

    fn update_limits_label(&self) {
        let show = |v: u64| if v == 0 { "∞".to_string() } else { rate(v) };
        let (ad, au) = self.session.alt_limits();
        let alt = self.session.alt();
        let schedule = match self.session.live().schedule {
            Some(s) => format!(" On a schedule: {}.", s.to_text()),
            None => String::new(),
        };
        self.alt_hint.set_label(&format!("↓ {}  ↑ {}.{schedule} Change them in Preferences.", show(ad), show(au)));
        self.preset_hint.set_label(&self.preset_text());
        let (ed, eu) = self.session.effective_limits();
        let lim = (ed > 0 || eu > 0).then(|| format!("↓ {}  ↑ {}", show(ed), show(eu)));
        let text = if alt {
            format!("Alternative limits  {}", lim.unwrap_or_else(|| "(none)".into()))
        } else {
            match (self.session.preset(), lim) {
                (Preset::Custom, None) => "No speed limits".to_string(),
                (Preset::Custom, Some(l)) => format!("Limits  {l}"),
                (p, None) => format!("{} preset", p.title()),
                (p, Some(l)) => format!("{}  {l}", p.title()),
            }
        };
        if self.limits_button.label().as_deref() != Some(text.as_str()) {
            self.limits_button.set_label(&text);
        }
    }

    fn open(&self, s: &Snapshot, containing: bool) {
        let path = content_path(s);
        let target = if path.exists() { path.clone() } else { s.save_dir.clone() };
        let launcher = gtk::FileLauncher::new(Some(&gio::File::for_path(&target)));
        let ui_toasts = self.toasts.clone();
        let done = move |r: Result<(), glib::Error>| {
            if let Err(e) = r {
                ui_toasts.add_toast(adw::Toast::new(&glib::markup_escape_text(&format!("Could not open it: {e}"))));
            }
        };
        if containing && path.exists() {
            launcher.open_containing_folder(Some(&self.window), None::<&gio::Cancellable>, done);
        } else {
            launcher.launch(Some(&self.window), None::<&gio::Cancellable>, done);
        }
    }

    /// Add magnet links / paths / info hashes from text.
    fn add_text(self: &Rc<Self>, text: &str, dir: Option<PathBuf>) {
        let text = text.trim();
        if text.is_empty() {
            return;
        }
        let text = crate::session::from_file_uri(text).unwrap_or_else(|| text.to_string());
        let (added, errors) = self.session.add_many(&text, dir);
        for e in errors {
            if e.contains("already") {
                self.toast("That torrent is already in the list");
            } else {
                self.toast(&format!("Could not add {e}"));
            }
        }
        if !added.is_empty() {
            self.soon();
        }
    }

    fn paste(self: &Rc<Self>) {
        let ui = self.clone();
        let clip = self.window.clipboard();
        glib::spawn_future_local(async move {
            if let Ok(Some(text)) = clip.read_text_future().await {
                *ui.offered.borrow_mut() = text.to_string();
                ui.add_text(&text, None);
            }
        });
    }

    fn check_clipboard(self: &Rc<Self>) {
        let ui = self.clone();
        let clip = self.window.clipboard();
        glib::spawn_future_local(async move {
            let Ok(Some(text)) = clip.read_text_future().await else { return };
            let text = text.trim().to_string();
            if !text.starts_with("magnet:?") || *ui.offered.borrow() == text {
                return;
            }
            *ui.offered.borrow_mut() = text.clone();
            let Ok(m) = Magnet::parse(&text) else { return };
            if ui.snaps.borrow().contains_key(&hex(&m.info_hash)) {
                return;
            }
            let name = m.name.clone().unwrap_or_else(|| "a magnet link".into());
            let toast = adw::Toast::builder()
                .title(glib::markup_escape_text(&format!("Copied: {name}")))
                .button_label("Add")
                .timeout(10)
                .build();
            let u = ui.clone();
            toast.connect_button_clicked(move |_| u.add_text(&text, None));
            ui.toasts.add_toast(toast);
        });
    }

    fn add_dialog(self: &Rc<Self>) {
        let dlg = adw::AlertDialog::new(Some("Add Torrent"), Some("Paste magnet links, or choose .torrent files."));
        let entry = gtk::Entry::builder()
            .placeholder_text("magnet:?xt=urn:btih:…")
            .activates_default(true)
            .hexpand(true)
            .build();
        let dir = Rc::new(RefCell::new(self.session.live().download_dir));
        let dir_label = label(&dir.borrow().display().to_string());
        dir_label.set_ellipsize(pango::EllipsizeMode::Middle);
        dir_label.set_hexpand(true);
        dir_label.add_css_class("dim-label");
        let change = gtk::Button::builder().icon_name("folder-open-symbolic").tooltip_text("Choose where to save").build();
        change.add_css_class("flat");
        let dir_row = hbox(8);
        let save = label("Save to");
        dir_row.append(&save);
        dir_row.append(&dir_label);
        dir_row.append(&change);
        let choose = gtk::Button::builder()
            .child(&adw::ButtonContent::builder().icon_name("document-open-symbolic").label("Choose .torrent Files…").build())
            .build();
        let body = vbox(12);
        body.append(&entry);
        body.append(&choose);
        body.append(&dir_row);
        dlg.set_extra_child(Some(&body));
        dlg.add_responses(&[("cancel", "Cancel"), ("add", "Add")]);
        dlg.set_response_appearance("add", adw::ResponseAppearance::Suggested);
        dlg.set_default_response(Some("add"));
        dlg.set_close_response("cancel");
        dlg.set_response_enabled("add", false);
        let d2 = dlg.clone();
        entry.connect_changed(move |e| d2.set_response_enabled("add", !e.text().trim().is_empty()));

        // Start with a magnet link from the clipboard, if there is one.
        let (e2, clip) = (entry.clone(), self.window.clipboard());
        glib::spawn_future_local(async move {
            if let Ok(Some(t)) = clip.read_text_future().await {
                if t.trim().starts_with("magnet:?") && e2.text().is_empty() {
                    e2.set_text(t.trim());
                    e2.select_region(0, -1);
                }
            }
        });

        let (ui, d2, dir2) = (self.clone(), dlg.clone(), dir.clone());
        choose.connect_clicked(move |_| {
            let (ui, d2, dir2) = (ui.clone(), d2.clone(), dir2.clone());
            glib::spawn_future_local(async move {
                let filter = gtk::FileFilter::new();
                filter.set_name(Some("Torrent files"));
                filter.add_pattern("*.torrent");
                filter.add_mime_type("application/x-bittorrent");
                let filters = gio::ListStore::new::<gtk::FileFilter>();
                filters.append(&filter);
                let fd = gtk::FileDialog::builder().title("Choose .torrent Files").modal(true).filters(&filters).build();
                fd.set_initial_folder(Some(&gio::File::for_path(session::home().join("Downloads"))));
                let Ok(files) = fd.open_multiple_future(Some(&ui.window)).await else { return };
                let mut any = false;
                for i in 0..files.n_items() {
                    if let Some(p) = files.item(i).and_downcast::<gio::File>().and_then(|f| f.path()) {
                        ui.add_text(&p.display().to_string(), Some(dir2.borrow().clone()));
                        any = true;
                    }
                }
                if any {
                    d2.close();
                }
            });
        });
        let (ui, dir2, dl) = (self.clone(), dir.clone(), dir_label.clone());
        change.connect_clicked(move |_| {
            let (ui, dir2, dl) = (ui.clone(), dir2.clone(), dl.clone());
            glib::spawn_future_local(async move {
                let fd = gtk::FileDialog::builder().title("Save Downloads To").modal(true).build();
                fd.set_initial_folder(Some(&gio::File::for_path(&*dir2.borrow())));
                if let Ok(Some(p)) = fd.select_folder_future(Some(&ui.window)).await.map(|f| f.path()) {
                    dl.set_label(&p.display().to_string());
                    *dir2.borrow_mut() = p;
                }
            });
        });
        let ui = self.clone();
        dlg.connect_response(None, move |_, r| {
            if r == "add" {
                ui.add_text(&entry.text(), Some(dir.borrow().clone()));
            }
        });
        dlg.present(Some(&self.window));
    }

    fn confirm_remove(self: &Rc<Self>, delete: bool) {
        let sel = self.selected();
        if sel.is_empty() {
            return;
        }
        let heading = if sel.len() == 1 { format!("Remove “{}”?", sel[0].name) } else { format!("Remove {} torrents?", sel.len()) };
        let body_text = |del: bool| {
            if del { "The downloaded files are deleted too. This can't be undone." } else { "The downloaded files stay on disk." }
        };
        let dlg = adw::AlertDialog::new(Some(&heading), Some(body_text(delete)));
        let check = gtk::CheckButton::with_label("Also delete the downloaded files");
        check.set_active(delete);
        check.set_halign(gtk::Align::Center);
        let d2 = dlg.clone();
        check.connect_toggled(move |c| {
            d2.set_body(body_text(c.is_active()));
            d2.set_response_appearance(
                "remove",
                if c.is_active() { adw::ResponseAppearance::Destructive } else { adw::ResponseAppearance::Suggested },
            );
        });
        dlg.set_extra_child(Some(&check));
        dlg.add_responses(&[("cancel", "Cancel"), ("remove", "Remove")]);
        dlg.set_response_appearance(
            "remove",
            if delete { adw::ResponseAppearance::Destructive } else { adw::ResponseAppearance::Suggested },
        );
        dlg.set_default_response(Some(if delete { "cancel" } else { "remove" }));
        dlg.set_close_response("cancel");
        let ui = self.clone();
        dlg.connect_response(None, move |_, r| {
            if r != "remove" {
                return;
            }
            let del = check.is_active();
            for s in &sel {
                let (sess, ih) = (ui.session.clone(), s.info_hash);
                ui.rt.spawn(async move { sess.remove(&ih, del).await });
            }
            ui.soon();
        });
        dlg.present(Some(&self.window));
    }

    // ------------------------------------------------------ statistics

    fn statistics(self: &Rc<Self>) {
        let graph = Graph::new(170);
        let page = vbox(18);
        page.set_margin_start(18);
        page.set_margin_end(18);
        page.set_margin_top(12);
        page.set_margin_bottom(18);
        page.append(&graph.root);
        let mut values = vec![];
        for (title, rows) in [
            ("This Session", &["Downloaded", "Uploaded", "Ratio", "Running for"][..]),
            ("All Time", &["Downloaded", "Uploaded", "Ratio"][..]),
            ("Right Now", &["Torrents", "Connections", "Speed limits", "Preset"][..]),
            ("fasT Protocol, This Session", &["Sent smaller by compression", "Received smaller by compression", "Blocks hash-checked on arrival"][..]),
        ] {
            let g = adw::PreferencesGroup::builder().title(title).build();
            for r in rows {
                let row = adw::ActionRow::builder().title(*r).build();
                let v = label("");
                v.add_css_class("numbers");
                v.set_selectable(true);
                row.add_suffix(&v);
                g.add(&row);
                values.push(v);
            }
            page.append(&g);
        }
        let view = adw::ToolbarView::new();
        view.add_top_bar(&adw::HeaderBar::new());
        view.set_content(Some(&gtk::ScrolledWindow::builder().child(&adw::Clamp::builder().child(&page).build()).propagate_natural_height(true).build()));
        let dlg = adw::Dialog::builder().title("Statistics").content_width(600).child(&view).build();
        *self.stats_view.borrow_mut() = Some(StatsView { graph, values });
        let ui = self.clone();
        dlg.connect_closed(move |_| *ui.stats_view.borrow_mut() = None);
        self.update_stats();
        dlg.present(Some(&self.window));
    }

    fn update_stats(&self) {
        let view = self.stats_view.borrow();
        let Some(v) = view.as_ref() else { return };
        v.graph.set(Some(&self.total_history.borrow()));
        let st = self.session.stats();
        let ratio = |down: u64, up: u64| if down == 0 { "-".to_string() } else { format!("{:.2}", up as f64 / down as f64) };
        let snaps = self.snaps.borrow();
        let count = |f: Filter| snaps.values().filter(|s| matches(f, s)).count();
        let (conns, max) = self.session.connections();
        let (ed, eu) = self.session.effective_limits();
        let show = |x: u64| if x == 0 { "none".to_string() } else { rate(x) };
        let texts = [
            size(st.session_down),
            size(st.session_up),
            ratio(st.session_down, st.session_up),
            duration(st.started.elapsed()),
            size(st.all_down),
            size(st.all_up),
            ratio(st.all_down, st.all_up),
            format!("{}: {} downloading, {} seeding", snaps.len(), count(Filter::Downloading), count(Filter::Seeding)),
            format!("{conns} of {max}"),
            format!("↓ {}  ↑ {}{}", show(ed), show(eu), if self.session.alt() { " (alternative)" } else { "" }),
            self.session.preset().title().to_string(),
            size(crate::fastproto::SAVED_UP.load(Ordering::Relaxed)),
            size(crate::fastproto::SAVED_DOWN.load(Ordering::Relaxed)),
            crate::fastproto::BLOCKS_CHECKED.load(Ordering::Relaxed).to_string(),
        ];
        for (l, t) in v.values.iter().zip(texts) {
            if l.label() != t {
                l.set_label(&t);
            }
        }
    }

    // ------------------------------------------------- create a torrent

    fn create_dialog(self: &Rc<Self>) {
        let src: Rc<RefCell<Option<PathBuf>>> = Rc::new(RefCell::new(None));
        let page = adw::PreferencesPage::new();
        let g = adw::PreferencesGroup::builder().title("What to Share").build();
        let what = adw::ActionRow::builder().title("File or folder").subtitle("Nothing chosen yet").build();
        let file_btn = gtk::Button::builder().label("File…").valign(gtk::Align::Center).build();
        let dir_btn = gtk::Button::builder().label("Folder…").valign(gtk::Align::Center).build();
        what.add_suffix(&file_btn);
        what.add_suffix(&dir_btn);
        g.add(&what);
        page.add(&g);
        let g = adw::PreferencesGroup::builder()
            .title("Trackers")
            .description("One address per line. Leave it empty to share through DHT and peer exchange only.")
            .build();
        let buf = gtk::TextBuffer::new(None);
        buf.set_text("udp://tracker.opentrackr.org:1337/announce\n");
        let tv = gtk::TextView::builder().buffer(&buf).monospace(true).wrap_mode(gtk::WrapMode::WordChar).build();
        tv.add_css_class("tracker-text");
        let sw = gtk::ScrolledWindow::builder().child(&tv).min_content_height(80).build();
        sw.add_css_class("card");
        g.add(&sw);
        page.add(&g);
        let g = adw::PreferencesGroup::builder().title("Options").build();
        let private = adw::SwitchRow::builder().title("Private").subtitle("Peers only through the trackers above, for private trackers").build();
        let comment = adw::EntryRow::builder().title("Comment").build();
        let sizes = gtk::StringList::new(&["Automatic", "64 KiB", "256 KiB", "1 MiB", "4 MiB", "16 MiB"]);
        let pieces = adw::ComboRow::builder().title("Piece size").subtitle("Automatic aims for 1,000 to 2,000 pieces").model(&sizes).build();
        let seed = adw::SwitchRow::builder().title("Start seeding it").subtitle("Adds it to fasT, sharing the files from where they are").active(true).build();
        g.add(&private);
        g.add(&comment);
        g.add(&pieces);
        g.add(&seed);
        page.add(&g);
        let progress = gtk::ProgressBar::builder().show_text(true).visible(false).build();
        let create = gtk::Button::builder().label("Create…").sensitive(false).halign(gtk::Align::Center).build();
        create.add_css_class("suggested-action");
        create.add_css_class("pill");
        let bottom = vbox(12);
        bottom.set_margin_start(18);
        bottom.set_margin_end(18);
        bottom.set_margin_top(6);
        bottom.set_margin_bottom(18);
        bottom.append(&progress);
        bottom.append(&create);
        let view = adw::ToolbarView::new();
        view.add_top_bar(&adw::HeaderBar::new());
        view.set_content(Some(&page));
        view.add_bottom_bar(&bottom);
        let dlg = adw::Dialog::builder().title("Create Torrent").content_width(560).content_height(640).child(&view).build();

        for (btn, folder) in [(file_btn, false), (dir_btn, true)] {
            let (ui, src, what, create) = (self.clone(), src.clone(), what.clone(), create.clone());
            btn.connect_clicked(move |_| {
                let (ui, src, what, create) = (ui.clone(), src.clone(), what.clone(), create.clone());
                glib::spawn_future_local(async move {
                    let fd = gtk::FileDialog::builder().title(if folder { "Folder to Share" } else { "File to Share" }).modal(true).build();
                    let picked = if folder { fd.select_folder_future(Some(&ui.window)).await } else { fd.open_future(Some(&ui.window)).await };
                    let Some(p) = picked.ok().and_then(|f| f.path()) else { return };
                    what.set_subtitle(&p.display().to_string());
                    *src.borrow_mut() = Some(p);
                    create.set_sensitive(true);
                });
            });
        }
        let (ui, d2) = (self.clone(), dlg.clone());
        create.connect_clicked(move |btn| {
            let Some(path) = src.borrow().clone() else { return };
            let (ui, d2, btn) = (ui.clone(), d2.clone(), btn.clone());
            let (page, progress, buf) = (page.clone(), progress.clone(), buf.clone());
            let (private, comment, pieces, seed) = (private.is_active(), comment.text().to_string(), pieces.selected(), seed.is_active());
            glib::spawn_future_local(async move {
                let name = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_else(|| "shared".into());
                let parent = path.parent().map(Path::to_path_buf).unwrap_or_else(session::home);
                let fd = gtk::FileDialog::builder().title("Save Torrent As").modal(true).initial_name(format!("{name}.torrent")).build();
                fd.set_initial_folder(Some(&gio::File::for_path(&parent)));
                let Some(out) = fd.save_future(Some(&ui.window)).await.ok().and_then(|f| f.path()) else { return };
                let text = buf.text(&buf.start_iter(), &buf.end_iter(), false).to_string();
                let trackers: Vec<String> = text.lines().map(str::trim).filter(|l| !l.is_empty()).map(str::to_string).collect();
                let piece = match pieces {
                    1 => Some(64 << 10),
                    2 => Some(256 << 10),
                    3 => Some(1 << 20),
                    4 => Some(4 << 20),
                    5 => Some(16 << 20),
                    _ => None,
                };
                let comment = (!comment.trim().is_empty()).then(|| comment.trim().to_string());
                page.set_sensitive(false);
                btn.set_sensitive(false);
                progress.set_visible(true);
                let done = Arc::new(std::sync::atomic::AtomicU64::new(0));
                let (d2_, p2) = (done.clone(), path.clone());
                let job = ui.rt.spawn_blocking(move || {
                    crate::metainfo::create_torrent(&p2, &trackers, piece, private, comment.as_deref(), |d, t| {
                        d2_.store(d * 1000 / t.max(1), Ordering::Relaxed)
                    })
                });
                let pb = progress.clone();
                let ticker = glib::timeout_add_local(Duration::from_millis(100), move || {
                    let f = done.load(Ordering::Relaxed) as f64 / 1000.0;
                    pb.set_fraction(f);
                    pb.set_text(Some(&format!("Reading and hashing… {:.0}%", f * 100.0)));
                    glib::ControlFlow::Continue
                });
                let result = job.await.map_err(anyhow::Error::from).and_then(|r| r);
                ticker.remove();
                let result = result.and_then(|data| {
                    std::fs::write(&out, &data)?;
                    Ok(crate::metainfo::Metainfo::parse(&data)?)
                });
                match result {
                    Ok(m) => {
                        if seed {
                            ui.add_text(&out.display().to_string(), Some(parent));
                        }
                        let magnet = crate::metainfo::magnet_link(&m.info_hash, &m.info.name, &m.trackers);
                        let file = out.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
                        let toast = adw::Toast::builder()
                            .title(glib::markup_escape_text(&format!("Created {file}")))
                            .button_label("Copy Magnet Link")
                            .timeout(10)
                            .build();
                        let u = ui.clone();
                        toast.connect_button_clicked(move |_| {
                            *u.offered.borrow_mut() = magnet.clone();
                            u.window.clipboard().set_text(&magnet);
                        });
                        ui.toasts.add_toast(toast);
                        d2.close();
                    }
                    Err(e) => {
                        ui.toast(&format!("Could not create the torrent: {e:#}"));
                        page.set_sensitive(true);
                        btn.set_sensitive(true);
                        progress.set_visible(false);
                    }
                }
            });
        });
        dlg.present(Some(&self.window));
    }

    // ------------------------------------------- per-torrent dialogs

    fn move_dialog(self: &Rc<Self>) {
        let sel = self.selected();
        let Some(first) = sel.first().cloned() else { return };
        let ui = self.clone();
        glib::spawn_future_local(async move {
            let fd = gtk::FileDialog::builder().title("Move Files To").modal(true).accept_label("Move Here").build();
            fd.set_initial_folder(Some(&gio::File::for_path(&first.save_dir)));
            let Some(to) = fd.select_folder_future(Some(&ui.window)).await.ok().and_then(|f| f.path()) else { return };
            let moving: Vec<_> = sel.iter().filter(|s| s.save_dir != to).collect();
            for s in &moving {
                ui.session.move_storage(&s.info_hash, to.clone());
            }
            if !moving.is_empty() {
                ui.toast(&format!("Moving {} to {}", if moving.len() == 1 { format!("“{}”", moving[0].name) } else { format!("{} torrents", moving.len()) }, to.display()));
            }
            ui.soon();
        });
    }

    fn torrent_limits_dialog(self: &Rc<Self>) {
        let sel = self.selected();
        let Some(first) = sel.first().cloned() else { return };
        let heading = if sel.len() == 1 { format!("Speed Limit for “{}”", first.name) } else { format!("Speed Limit for {} Torrents", sel.len()) };
        let dlg = adw::AlertDialog::new(Some(&heading), Some("In KiB/s. 0 means no limit of its own; the overall limits still apply."));
        let down = gtk::SpinButton::with_range(0.0, 10_000_000.0, 100.0);
        let up = gtk::SpinButton::with_range(0.0, 10_000_000.0, 100.0);
        down.set_value((first.down_limit / 1024) as f64);
        up.set_value((first.up_limit / 1024) as f64);
        let grid = gtk::Grid::builder().row_spacing(8).column_spacing(12).halign(gtk::Align::Center).build();
        grid.attach(&label("Download"), 0, 0, 1, 1);
        grid.attach(&down, 1, 0, 1, 1);
        grid.attach(&label("Upload"), 0, 1, 1, 1);
        grid.attach(&up, 1, 1, 1, 1);
        dlg.set_extra_child(Some(&grid));
        dlg.add_responses(&[("cancel", "Cancel"), ("set", "Set")]);
        dlg.set_response_appearance("set", adw::ResponseAppearance::Suggested);
        dlg.set_default_response(Some("set"));
        dlg.set_close_response("cancel");
        let ui = self.clone();
        dlg.connect_response(None, move |_, r| {
            if r == "set" {
                for s in &sel {
                    ui.session.set_torrent_limits(&s.info_hash, down.value() as u64 * 1024, up.value() as u64 * 1024);
                }
                ui.soon();
            }
        });
        dlg.present(Some(&self.window));
    }

    fn add_trackers_dialog(self: &Rc<Self>) {
        let sel = self.selected();
        if sel.is_empty() {
            return;
        }
        let dlg = adw::AlertDialog::new(Some("Add Trackers"), Some("One address per line: udp://, http:// or https://."));
        let buf = gtk::TextBuffer::new(None);
        let tv = gtk::TextView::builder().buffer(&buf).monospace(true).wrap_mode(gtk::WrapMode::WordChar).build();
        tv.add_css_class("tracker-text");
        let sw = gtk::ScrolledWindow::builder().child(&tv).min_content_height(120).min_content_width(380).build();
        sw.add_css_class("card");
        dlg.set_extra_child(Some(&sw));
        dlg.add_responses(&[("cancel", "Cancel"), ("add", "Add")]);
        dlg.set_response_appearance("add", adw::ResponseAppearance::Suggested);
        dlg.set_close_response("cancel");
        let ui = self.clone();
        dlg.connect_response(None, move |_, r| {
            if r != "add" {
                return;
            }
            let text = buf.text(&buf.start_iter(), &buf.end_iter(), false).to_string();
            let urls: Vec<String> = text
                .split_whitespace()
                .filter(|u| ["udp://", "http://", "https://"].iter().any(|p| u.starts_with(p)))
                .map(str::to_string)
                .collect();
            if urls.is_empty() {
                ui.toast("No tracker addresses found");
                return;
            }
            for s in &sel {
                ui.session.add_trackers(&s.info_hash, urls.clone());
            }
            ui.toast(&format!("Added {}", plural(urls.len(), "tracker", "trackers")));
            ui.soon();
        });
        dlg.present(Some(&self.window));
        tv.grab_focus();
    }

    // ------------------------------------------------------- preferences

    /// A row that shows a folder, with a button to choose one and, when the
    /// setting is optional, one to turn it off.
    fn folder_row(
        self: &Rc<Self>,
        title: &str,
        off: &str,
        current: Option<PathBuf>,
        optional: bool,
        set: impl Fn(&Rc<Ui>, Option<PathBuf>) + 'static,
    ) -> adw::ActionRow {
        let row = adw::ActionRow::builder().title(title).build();
        let show: Rc<dyn Fn(&Option<PathBuf>)> = {
            let (row, off) = (row.clone(), off.to_string());
            Rc::new(move |p: &Option<PathBuf>| row.set_subtitle(&p.as_ref().map(|p| p.display().to_string()).unwrap_or_else(|| off.clone())))
        };
        show(&current);
        let pick = gtk::Button::builder().icon_name("folder-open-symbolic").valign(gtk::Align::Center).tooltip_text("Choose…").build();
        pick.add_css_class("flat");
        let clear = gtk::Button::builder()
            .icon_name("edit-clear-symbolic")
            .valign(gtk::Align::Center)
            .tooltip_text("Turn off")
            .visible(optional && current.is_some())
            .build();
        clear.add_css_class("flat");
        row.add_suffix(&clear);
        row.add_suffix(&pick);
        row.set_activatable_widget(Some(&pick));
        let set = Rc::new(set);
        let start = Rc::new(RefCell::new(current.unwrap_or_else(session::home)));
        let (ui, s2, sh, cl, st, t) = (self.clone(), set.clone(), show.clone(), clear.clone(), start.clone(), title.to_string());
        pick.connect_clicked(move |_| {
            let (ui, s2, sh, cl, st, t) = (ui.clone(), s2.clone(), sh.clone(), cl.clone(), st.clone(), t.clone());
            glib::spawn_future_local(async move {
                let fd = gtk::FileDialog::builder().title(t).modal(true).build();
                fd.set_initial_folder(Some(&gio::File::for_path(&*st.borrow())));
                let Some(p) = fd.select_folder_future(Some(&ui.window)).await.ok().and_then(|f| f.path()) else { return };
                sh(&Some(p.clone()));
                cl.set_visible(optional);
                *st.borrow_mut() = p.clone();
                s2(&ui, Some(p));
            });
        });
        let ui = self.clone();
        clear.connect_clicked(move |c| {
            show(&None);
            c.set_visible(false);
            set(&ui, None);
        });
        row
    }

    fn preferences(self: &Rc<Self>) {
        let dlg = adw::PreferencesDialog::new();
        let restart = Rc::new(Cell::new(false));
        let c = Config::load();
        let live = self.session.live();
        let save = |k: &str, v: String| session::save_keys(&[(k, v)]);

        let spin = |title: &str, subtitle: &str, min: f64, max: f64, step: f64, value: f64| {
            let r = adw::SpinRow::with_range(min, max, step);
            r.set_title(title);
            r.set_subtitle(subtitle);
            r.set_value(value);
            r
        };
        let switch = |title: &str, subtitle: &str, on: bool| adw::SwitchRow::builder().title(title).subtitle(subtitle).active(on).build();

        // ---- General
        let page = adw::PreferencesPage::builder().title("General").icon_name("folder-download-symbolic").build();
        let g = adw::PreferencesGroup::builder().title("Saving").build();
        g.add(&self.folder_row("Download folder", "", Some(live.download_dir.clone()), false, move |ui, p| {
            let Some(p) = p else { return };
            let mut live = ui.session.live();
            live.download_dir = p.clone();
            ui.session.set_live(live);
            save("download_dir", p.display().to_string());
        }));
        g.add(&self.folder_row(
            "Move finished downloads to",
            "Off: they stay where they downloaded",
            live.completed_dir.clone(),
            true,
            |ui, p| ui.session.set_completed_dir(p),
        ));
        let free = spin("Keep free disk space (MiB)", "Downloads stop before the disk gets fuller than this", 0.0, 10_000_000.0, 256.0, (c.min_free >> 20) as f64);
        let ui = self.clone();
        free.connect_value_notify(move |r| {
            ui.session.set_min_free((r.value() as u64) << 20);
            save("min_free_mib", (r.value() as u64).to_string());
        });
        g.add(&free);
        page.add(&g);

        let g = adw::PreferencesGroup::builder()
            .title("Adding Torrents")
            .description("fasT adds .torrent files that appear in the watch folder, then renames them to .torrent.added.")
            .build();
        g.add(&self.folder_row("Watch folder", "Off", live.watch_dir.clone(), true, |ui, p| ui.session.set_watch_dir(p)));
        page.add(&g);

        let g = adw::PreferencesGroup::builder().title("When a Download Finishes").build();
        let notify = switch("Notify me", "Show a desktop notification", live.notify);
        let ui = self.clone();
        notify.connect_active_notify(move |r| {
            let mut live = ui.session.live();
            live.notify = r.is_active();
            ui.session.set_live(live);
            save("notify", if r.is_active() { "yes" } else { "no" }.into());
        });
        g.add(&notify);
        let ratio = spin("Stop seeding at ratio", "Pause after uploading this many times its size; 0 means keep seeding", 0.0, 100.0, 0.1, live.seed_ratio);
        ratio.set_digits(1);
        let ui = self.clone();
        ratio.connect_value_notify(move |r| {
            let mut live = ui.session.live();
            live.seed_ratio = r.value();
            ui.session.set_live(live);
            save("seed_ratio", format!("{:.1}", r.value()));
        });
        g.add(&ratio);
        page.add(&g);

        let g = adw::PreferencesGroup::builder().title("Running").build();
        let bg = switch(
            "Keep running in the background",
            "Closing the window keeps downloads and seeding going. Open fasT again to see it; quit from the main menu.",
            c.background,
        );
        let ui = self.clone();
        bg.connect_active_notify(move |r| {
            ui.window.set_hide_on_close(r.is_active());
            save("background", if r.is_active() { "yes" } else { "no" }.into());
        });
        g.add(&bg);
        let login = switch("Start when I log in", "Starts in the background, with the window closed", autostart_enabled());
        let ui = self.clone();
        login.connect_active_notify(move |r| {
            if let Err(e) = set_autostart(r.is_active()) {
                ui.toast(&format!("Could not change the login setting: {e}"));
            }
        });
        g.add(&login);
        page.add(&g);

        let g = adw::PreferencesGroup::builder().title("Updates").build();
        let modes = gtk::StringList::new(&["Install automatically", "Only tell me", "Off"]);
        let mode = self.session.updater.mode();
        let updates = adw::ComboRow::builder()
            .title("New versions of fasT")
            .subtitle(self.update_summary(mode))
            .model(&modes)
            .selected(update::Mode::ALL.iter().position(|m| *m == mode).unwrap_or(0) as u32)
            .build();
        let ui = self.clone();
        updates.connect_selected_notify(move |r| {
            let m = update::Mode::ALL.get(r.selected() as usize).copied().unwrap_or(update::Mode::Auto);
            ui.session.set_updates(m);
            r.set_subtitle(&ui.update_summary(m));
        });
        g.add(&updates);
        page.add(&g);
        dlg.add(&page);

        // ---- Speed
        let page = adw::PreferencesPage::builder().title("Speed").icon_name("network-transmit-receive-symbolic").build();
        let guard = Rc::new(Cell::new(false));

        let g = adw::PreferencesGroup::builder()
            .title("Your Connection")
            .description("The presets size themselves to it. Enter your plan's speeds or measure them; 0 means not known.")
            .build();
        let line_down = spin("Download (Mbit/s)", "", 0.0, 100_000.0, 10.0, session::bytes_to_mbit(live.line.0).parse().unwrap_or(0.0));
        let line_up = spin("Upload (Mbit/s)", "", 0.0, 100_000.0, 10.0, session::bytes_to_mbit(live.line.1).parse().unwrap_or(0.0));
        let measure = adw::ActionRow::builder()
            .title("Measure my connection")
            .subtitle("About 20 seconds, using speed.cloudflare.com. Anything else using the internet lowers the result.")
            .build();
        let measure_btn = gtk::Button::builder().label("Measure").valign(gtk::Align::Center).build();
        measure.add_suffix(&measure_btn);
        g.add(&line_down);
        g.add(&line_up);
        g.add(&measure);
        page.add(&g);

        let g = adw::PreferencesGroup::builder().title("Preset").description("Sets speed limits and connections together, right away.").build();
        let mut preset_checks: Vec<(Preset, gtk::CheckButton)> = vec![];
        for p in Preset::ALL.into_iter().chain([Preset::Custom]) {
            let check = gtk::CheckButton::new();
            if let Some((_, first)) = preset_checks.first() {
                check.set_group(Some(first));
            }
            let row = adw::ActionRow::builder().title(p.title()).subtitle(p.description()).build();
            row.add_prefix(&check);
            row.set_activatable_widget(Some(&check));
            g.add(&row);
            preset_checks.push((p, check));
        }
        page.add(&g);

        let g = adw::PreferencesGroup::builder().title("Speed Limits").description("In KiB/s; 0 means no limit. Also in the bar at the bottom of the window.").build();
        let down = spin("Download", "", 0.0, 10_000_000.0, 100.0, 0.0);
        let up = spin("Upload", "", 0.0, 10_000_000.0, 100.0, 0.0);
        g.add(&down);
        g.add(&up);
        page.add(&g);

        let g = adw::PreferencesGroup::builder()
            .title("Connections")
            .description("These apply right away. Changing them switches the preset to Custom.")
            .build();
        let active = spin("Downloads at once", "Others wait as Queued; 0 means no limit", 0.0, 100.0, 1.0, 0.0);
        let conns = spin("Connections, all torrents", "Most connections open at once", 50.0, 5000.0, 50.0, 0.0);
        let peers = spin("Connections per torrent", "Most peers for one torrent", 10.0, 1000.0, 10.0, 0.0);
        let slots = spin("Upload slots per torrent", "Peers uploaded to at once", 1.0, 200.0, 1.0, 0.0);
        for r in [&active, &conns, &peers, &slots] {
            g.add(r);
        }
        page.add(&g);

        // Show what the session uses now, without the handlers reacting.
        let sync: Rc<dyn Fn()> = {
            let (ui, guard) = (self.clone(), guard.clone());
            let (checks, down, up) = (preset_checks.clone(), down.clone(), up.clone());
            let (active, conns, peers, slots) = (active.clone(), conns.clone(), peers.clone(), slots.clone());
            Rc::new(move || {
                guard.set(true);
                let preset = ui.session.preset();
                for (p, c) in &checks {
                    c.set_active(*p == preset);
                }
                let (d, u) = ui.session.limits();
                down.set_value((d / 1024) as f64);
                up.set_value((u / 1024) as f64);
                let (c, p, s) = ui.session.tuning_now();
                active.set_value(ui.session.live().max_active_downloads as f64);
                conns.set_value(c as f64);
                peers.set_value(p as f64);
                slots.set_value(s as f64);
                guard.set(false);
                ui.sync_limits();
            })
        };
        sync();
        for (p, check) in &preset_checks {
            let (ui, guard, sync, p) = (self.clone(), guard.clone(), sync.clone(), *p);
            check.connect_toggled(move |c| {
                if c.is_active() && !guard.get() {
                    ui.session.apply_preset(p);
                    sync();
                }
            });
        }
        for r in [&down, &up] {
            let (ui, guard, sync, down, up) = (self.clone(), guard.clone(), sync.clone(), down.clone(), up.clone());
            r.connect_value_notify(move |_| {
                if !guard.get() {
                    ui.session.set_limits(down.value() as u64 * 1024, up.value() as u64 * 1024);
                    sync();
                }
            });
        }
        {
            let (ui, guard) = (self.clone(), guard.clone());
            active.connect_value_notify(move |r| {
                if !guard.get() {
                    ui.session.set_max_active(r.value() as usize);
                    ui.sync_limits();
                }
            });
        }
        for r in [&conns, &peers, &slots] {
            let (ui, guard, sync) = (self.clone(), guard.clone(), sync.clone());
            let (conns, peers, slots) = (conns.clone(), peers.clone(), slots.clone());
            r.connect_value_notify(move |_| {
                if !guard.get() {
                    ui.session.set_tuning(conns.value() as usize, peers.value() as usize, slots.value() as usize);
                    sync();
                }
            });
        }
        for r in [&line_down, &line_up] {
            let (ui, guard, sync, ld, lu) = (self.clone(), guard.clone(), sync.clone(), line_down.clone(), line_up.clone());
            r.connect_value_notify(move |_| {
                if !guard.get() {
                    ui.session.set_line(session::mbit_to_bytes(ld.value()), session::mbit_to_bytes(lu.value()));
                    sync();
                }
            });
        }
        {
            let (ui, guard, sync, ld, lu, row) = (self.clone(), guard.clone(), sync.clone(), line_down.clone(), line_up.clone(), measure.clone());
            measure_btn.connect_clicked(move |btn| {
                btn.set_sensitive(false);
                let progress = Arc::new(crate::speedtest::Progress::default());
                let job = ui.rt.spawn(crate::speedtest::run(8.0, progress.clone()));
                let r2 = row.clone();
                let ticker = glib::timeout_add_local(Duration::from_millis(250), move || {
                    let now = session::bytes_to_mbit(progress.rate.load(Ordering::Relaxed));
                    r2.set_subtitle(&if progress.uploading.load(Ordering::Relaxed) {
                        format!("Download {} Mbit/s. Measuring upload: {now} Mbit/s…", session::bytes_to_mbit(progress.down.load(Ordering::Relaxed)))
                    } else {
                        format!("Measuring download: {now} Mbit/s…")
                    });
                    glib::ControlFlow::Continue
                });
                let (ui, guard, sync, ld, lu, row, btn) = (ui.clone(), guard.clone(), sync.clone(), ld.clone(), lu.clone(), row.clone(), btn.clone());
                glib::spawn_future_local(async move {
                    let result = job.await.map_err(anyhow::Error::from).and_then(|r| r);
                    ticker.remove();
                    btn.set_sensitive(true);
                    match result {
                        Ok((d, u)) => {
                            row.set_subtitle(&format!(
                                "Measured {} Mbit/s down, {} Mbit/s up. The presets now use these.",
                                session::bytes_to_mbit(d),
                                session::bytes_to_mbit(u)
                            ));
                            ui.session.set_line(d, u);
                            guard.set(true);
                            ld.set_value(session::bytes_to_mbit(d).parse().unwrap_or(0.0));
                            lu.set_value(session::bytes_to_mbit(u).parse().unwrap_or(0.0));
                            guard.set(false);
                            sync();
                        }
                        Err(e) => row.set_subtitle(&format!("Could not measure: {e:#}")),
                    }
                });
            });
        }

        let g = adw::PreferencesGroup::builder()
            .title("Alternative Speed Limits")
            .description("A slower set to switch to from the bar at the bottom of the window, or on a schedule. In KiB/s; 0 means no limit.")
            .build();
        let (ad, au) = self.session.alt_limits();
        let alt_down = spin("Download", "", 0.0, 10_000_000.0, 100.0, (ad / 1024) as f64);
        let alt_up = spin("Upload", "", 0.0, 10_000_000.0, 100.0, (au / 1024) as f64);
        let alt_now = switch("Use them now", "", self.session.alt());
        let sched = live.schedule;
        let on_schedule = switch("Switch on by schedule", "On at the start time, off at the end; switching by hand in between sticks", sched.is_some());
        let from = spin("From (hour)", "0 to 23", 0.0, 23.0, 1.0, sched.map_or(8, |s| s.from / 60) as f64);
        let to = spin("Until (hour)", "Earlier than From runs overnight", 0.0, 23.0, 1.0, sched.map_or(23, |s| s.to / 60) as f64);
        let days = adw::ComboRow::builder()
            .title("Days")
            .model(&gtk::StringList::new(&["Every day", "Weekdays", "Weekends"]))
            .selected(match sched.map(|s| s.days) {
                Some(session::Days::Weekdays) => 1,
                Some(session::Days::Weekends) => 2,
                _ => 0,
            })
            .build();
        for r in [&alt_down, &alt_up] {
            let (ui, d, u) = (self.clone(), alt_down.clone(), alt_up.clone());
            r.connect_value_notify(move |_| {
                ui.session.set_alt_limits(d.value() as u64 * 1024, u.value() as u64 * 1024);
                ui.sync_limits();
            });
        }
        let ui = self.clone();
        alt_now.connect_active_notify(move |r| {
            ui.session.set_alt(r.is_active());
            ui.sync_limits();
        });
        let apply_schedule: Rc<dyn Fn()> = {
            let (ui, on, from, to, days) = (self.clone(), on_schedule.clone(), from.clone(), to.clone(), days.clone());
            Rc::new(move || {
                for r in [&from, &to] {
                    r.set_sensitive(on.is_active());
                }
                days.set_sensitive(on.is_active());
                let s = on.is_active().then(|| Schedule {
                    from: from.value() as u16 * 60,
                    to: to.value() as u16 * 60,
                    days: match days.selected() {
                        1 => session::Days::Weekdays,
                        2 => session::Days::Weekends,
                        _ => session::Days::Every,
                    },
                });
                if s != ui.session.live().schedule {
                    ui.session.set_schedule(s);
                }
                ui.sync_limits();
            })
        };
        apply_schedule();
        let f = apply_schedule.clone();
        on_schedule.connect_active_notify(move |_| f());
        let f = apply_schedule.clone();
        from.connect_value_notify(move |_| f());
        let f = apply_schedule.clone();
        to.connect_value_notify(move |_| f());
        days.connect_selected_notify(move |_| apply_schedule());
        for r in [alt_down.upcast_ref::<gtk::Widget>(), alt_up.upcast_ref(), alt_now.upcast_ref(), on_schedule.upcast_ref(), from.upcast_ref(), to.upcast_ref(), days.upcast_ref()] {
            g.add(r);
        }
        page.add(&g);
        dlg.add(&page);

        // ---- Network (applies after a restart)
        let page = adw::PreferencesPage::builder().title("Network").icon_name("network-server-symbolic").build();
        let g = adw::PreferencesGroup::builder().title("Connection").description("These apply the next time fasT starts.").build();
        let port = spin("Listening port", "TCP and UDP", 1024.0, 65535.0, 1.0, c.port as f64);
        let fwd = switch("Open the port on the router", "Uses UPnP or NAT-PMP", c.port_forwarding);
        let dht = switch("DHT", "Find peers without trackers", c.dht);
        let modes = gtk::StringList::new(&["Prefer encrypted", "Require encrypted", "Off"]);
        let enc = adw::ComboRow::builder()
            .title("Encryption")
            .subtitle("Prefer tries encrypted first and falls back to plain")
            .model(&modes)
            .selected(match c.encryption {
                crate::mse::Encryption::Prefer => 0,
                crate::mse::Encryption::Require => 1,
                crate::mse::Encryption::Off => 2,
            })
            .build();
        let r2 = restart.clone();
        port.connect_value_notify(move |r| {
            save("port", (r.value() as u16).to_string());
            r2.set(true);
        });
        let r2 = restart.clone();
        fwd.connect_active_notify(move |r| {
            save("port_forwarding", if r.is_active() { "yes" } else { "no" }.into());
            r2.set(true);
        });
        let r2 = restart.clone();
        dht.connect_active_notify(move |r| {
            save("dht", if r.is_active() { "yes" } else { "no" }.into());
            r2.set(true);
        });
        let r2 = restart.clone();
        enc.connect_selected_notify(move |r| {
            let e = match r.selected() {
                1 => crate::mse::Encryption::Require,
                2 => crate::mse::Encryption::Off,
                _ => crate::mse::Encryption::Prefer,
            };
            save("encryption", e.name().into());
            r2.set(true);
        });
        g.add(&port);
        g.add(&fwd);
        g.add(&dht);
        g.add(&enc);
        page.add(&g);
        let g = adw::PreferencesGroup::builder().title("Peers").build();
        let info = switch(
            "Show their country and network",
            "Country and ISP from DB-IP.com's free data, downloaded about once a month (10 MB). Lookups stay on this computer.",
            live.peer_info,
        );
        let s2 = self.session.clone();
        info.connect_active_notify(move |r| s2.set_peer_info(r.is_active()));
        g.add(&info);
        let utp = switch(
            "uTP connections",
            "Peers can also connect over UDP on the same port (most clients try that first), and fasT uses it when TCP can't reach a peer",
            self.session.utp_enabled(),
        );
        let s2 = self.session.clone();
        utp.connect_active_notify(move |r| s2.set_utp(r.is_active()));
        g.add(&utp);
        let chat = switch(
            "Chat with other fasT users",
            "They can ask to chat on torrents you share; nothing is sent until you accept. Chats aren't saved.",
            self.session.chat_enabled(),
        );
        let s2 = self.session.clone();
        chat.connect_active_notify(move |r| s2.set_chat(r.is_active()));
        g.add(&chat);
        let name = adw::EntryRow::builder().title("Your name in chats (empty: they see your address)").show_apply_button(true).build();
        name.set_text(&self.session.chat_name());
        let s2 = self.session.clone();
        name.connect_apply(move |r| {
            s2.set_chat_name(&r.text());
            r.set_text(&s2.chat_name());
        });
        g.add(&name);
        let about = adw::EntryRow::builder().title("About you (sent only to people you ask or accept)").show_apply_button(true).build();
        about.set_text(&self.session.chat_about());
        let s2 = self.session.clone();
        about.connect_apply(move |r| {
            s2.set_chat_about(&r.text());
            r.set_text(&s2.chat_about());
        });
        g.add(&about);
        page.add(&g);
        dlg.add(&page);

        let ui = self.clone();
        dlg.connect_closed(move |_| {
            if restart.get() {
                ui.toast("Restart fasT to use the new network settings");
            }
        });
        dlg.present(Some(&self.window));
    }
}

struct StatsView {
    graph: Graph,
    values: Vec<gtk::Label>,
}

// ------------------------------------------------------- login autostart

#[cfg(windows)]
fn autostart_enabled() -> bool {
    crate::platform::autostart::enabled()
}

#[cfg(windows)]
fn set_autostart(on: bool) -> std::io::Result<()> {
    crate::platform::autostart::set(on)
}

#[cfg(not(windows))]
fn autostart_enabled() -> bool {
    autostart_path().exists()
}

#[cfg(not(windows))]
fn autostart_path() -> PathBuf {
    let config = session::config_path();
    config.parent().and_then(Path::parent).map(Path::to_path_buf).unwrap_or_else(session::home).join("autostart").join(format!("{APP_ID}.desktop"))
}

/// The command that runs this program: the one on PATH (e.g. ~/.local/bin/fast)
/// when it is this program, else the program's own path.
#[cfg(not(windows))]
fn fast_command() -> String {
    let exe = std::env::current_exe().ok().and_then(|e| e.canonicalize().ok());
    if let (Some(exe), Some(path)) = (&exe, std::env::var_os("PATH")) {
        for dir in std::env::split_paths(&path) {
            let c = dir.join("fast");
            if c.canonicalize().ok().as_ref() == Some(exe) {
                return c.display().to_string();
            }
        }
    }
    exe.map(|e| e.display().to_string()).unwrap_or_else(|| "fast".into())
}

#[cfg(not(windows))]
fn set_autostart(on: bool) -> std::io::Result<()> {
    let path = autostart_path();
    if !on {
        return match std::fs::remove_file(&path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        };
    }
    if let Some(d) = path.parent() {
        std::fs::create_dir_all(d)?;
    }
    let cmd = fast_command();
    let cmd = if cmd.contains(' ') { format!("\"{cmd}\"") } else { cmd };
    std::fs::write(
        &path,
        format!(
            "[Desktop Entry]\nType=Application\nName=fasT\nComment=Keep downloading and seeding in the background\n\
             Exec={cmd} --background\nIcon={APP_ID}\nTerminal=false\nX-GNOME-Autostart-enabled=true\n"
        ),
    )
}
