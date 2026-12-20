//! The terminal interface.

use crate::metainfo::hex;
use crate::session::{Session, expand_tilde};
use crate::torrent::{Snapshot, State};
use anyhow::Result;
use ratatui::crossterm::event::{self, DisableBracketedPaste, EnableBracketedPaste, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use ratatui::crossterm::execute;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style, Stylize};
use ratatui::text::{Line, Span, Text};
use ratatui::widgets::{Block, Borders, Cell, Clear, Paragraph, Row, Table, TableState, Tabs, Wrap};
use ratatui::{DefaultTerminal, Frame};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub fn size(b: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = b as f64;
    let mut u = 0;
    while v >= 1024.0 && u < UNITS.len() - 1 {
        v /= 1024.0;
        u += 1;
    }
    if u == 0 { format!("{b} B") } else { format!("{v:.1} {}", UNITS[u]) }
}

pub fn rate(b: u64) -> String {
    if b == 0 { "-".into() } else { format!("{}/s", size(b)) }
}

pub fn duration(d: Duration) -> String {
    let s = d.as_secs();
    if s >= 86400 * 2 {
        format!("{}d {}h", s / 86400, s % 86400 / 3600)
    } else if s >= 3600 {
        format!("{}h {:02}m", s / 3600, s % 3600 / 60)
    } else if s >= 60 {
        format!("{}m {:02}s", s / 60, s % 60)
    } else {
        format!("{s}s")
    }
}

pub fn ago(unix: u64) -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
    if unix == 0 || unix > now {
        return "just now".into();
    }
    let s = now - unix;
    if s < 60 { "just now".into() } else { format!("{} ago", duration(Duration::from_secs(s))) }
}

fn state_color(s: State) -> Color {
    match s {
        State::Downloading => Color::Cyan,
        State::Seeding => Color::Green,
        State::Paused => Color::DarkGray,
        State::Error => Color::Red,
        State::Moving => Color::Yellow,
        State::Checking => Color::Yellow,
        State::Metadata => Color::Magenta,
        State::Queued => Color::Blue,
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Filter {
    All,
    Active,
    Seeding,
    Queued,
    Paused,
    Errors,
}

impl Filter {
    fn next(self) -> Filter {
        match self {
            Filter::All => Filter::Active,
            Filter::Active => Filter::Seeding,
            Filter::Seeding => Filter::Queued,
            Filter::Queued => Filter::Paused,
            Filter::Paused => Filter::Errors,
            Filter::Errors => Filter::All,
        }
    }
    fn label(self) -> &'static str {
        match self {
            Filter::All => "all",
            Filter::Active => "downloading",
            Filter::Seeding => "seeding",
            Filter::Queued => "queued",
            Filter::Paused => "paused",
            Filter::Errors => "errors",
        }
    }
    fn matches(self, s: &Snapshot) -> bool {
        match self {
            Filter::All => true,
            Filter::Active => matches!(s.state, State::Downloading | State::Metadata | State::Checking),
            Filter::Seeding => s.state == State::Seeding,
            Filter::Queued => s.state == State::Queued,
            Filter::Paused => s.state == State::Paused,
            Filter::Errors => s.state == State::Error,
        }
    }
}

const ACCENT: Color = Color::Cyan;
const TABS: [&str; 4] = ["General", "Peers", "Files", "Trackers"];

enum Mode {
    Normal,
    Add { input: String, dir: String, field: usize, pick: Option<usize> },
    Confirm { ih: [u8; 20], name: String, delete: bool },
    Limits { down: String, up: String, field: usize },
    Help,
    Magnet(String),
    Search,
}

struct App {
    s: Arc<Session>,
    rt: tokio::runtime::Handle,
    all: Vec<Arc<Snapshot>>,
    snaps: Vec<Arc<Snapshot>>,
    filter: Filter,
    search: String,
    selected_hash: Option<[u8; 20]>,
    table: TableState,
    tab: usize,
    mode: Mode,
    message: Option<(String, Instant, bool)>,
    file_focus: bool,
    file_cursor: usize,
    detail_scroll: usize,
    suggestions: Vec<PathBuf>,
    quit: bool,
}

pub fn run(s: Arc<Session>, rt: tokio::runtime::Handle, errors: Vec<String>) -> Result<()> {
    s.start_geo(&rt);
    s.updater.start(&rt);
    let mut terminal = ratatui::init();
    let _ = execute!(std::io::stdout(), EnableBracketedPaste);
    let mut app = App {
        s,
        rt,
        all: vec![],
        snaps: vec![],
        filter: Filter::All,
        search: String::new(),
        selected_hash: None,
        table: TableState::default().with_selected(Some(0)),
        tab: 0,
        mode: Mode::Normal,
        message: None,
        file_focus: false,
        file_cursor: 0,
        detail_scroll: 0,
        suggestions: vec![],
        quit: false,
    };
    if !errors.is_empty() {
        app.error(errors.join("; "));
    }
    let res = app.main_loop(&mut terminal);
    let _ = execute!(std::io::stdout(), DisableBracketedPaste);
    ratatui::restore();
    res
}

impl App {
    fn info(&mut self, m: impl Into<String>) {
        self.message = Some((m.into(), Instant::now(), false));
    }
    fn error(&mut self, m: impl Into<String>) {
        self.message = Some((m.into(), Instant::now(), true));
    }

    fn selected(&self) -> Option<&Arc<Snapshot>> {
        self.table.selected().and_then(|i| self.snaps.get(i))
    }

    /// Apply the filter and search, keeping the cursor on the same torrent.
    fn refresh_view(&mut self) {
        let needle = self.search.to_lowercase();
        self.snaps = self
            .all
            .iter()
            .filter(|s| self.filter.matches(s) && (needle.is_empty() || s.name.to_lowercase().contains(&needle)))
            .cloned()
            .collect();
        let pos = self.selected_hash.and_then(|h| self.snaps.iter().position(|s| s.info_hash == h));
        match pos {
            Some(p) => self.table.select(Some(p)),
            None if self.snaps.is_empty() => self.table.select(Some(0)),
            None => {
                let i = self.table.selected().unwrap_or(0).min(self.snaps.len() - 1);
                self.table.select(Some(i));
            }
        }
        self.selected_hash = self.selected().map(|s| s.info_hash);
        self.s.set_detail(self.selected_hash);
    }

    fn select_index(&mut self, i: usize) {
        self.table.select(Some(i));
        self.selected_hash = self.snaps.get(i).map(|s| s.info_hash);
        self.detail_scroll = 0;
    }

    fn main_loop(&mut self, terminal: &mut DefaultTerminal) -> Result<()> {
        let mut last_draw = Instant::now() - Duration::from_secs(1);
        loop {
            if last_draw.elapsed() >= Duration::from_millis(250) {
                self.all = self.s.snapshots();
                last_draw = Instant::now();
            }
            self.refresh_view();
            if self.message.as_ref().is_some_and(|m| m.1.elapsed() > Duration::from_secs(if m.2 { 12 } else { 5 })) {
                self.message = None;
            }
            terminal.draw(|f| self.draw(f))?;
            if event::poll(Duration::from_millis(250))? {
                match event::read()? {
                    Event::Key(k) if k.kind != KeyEventKind::Release => self.on_key(k),
                    Event::Paste(text) => self.on_paste(&text),
                    _ => {}
                }
            }
            if self.quit {
                return Ok(());
            }
        }
    }

    // ------------------------------------------------------------ input

    fn on_paste(&mut self, text: &str) {
        let text = text.trim();
        match &mut self.mode {
            Mode::Add { input, dir, field, .. } => {
                if *field == 0 {
                    if !input.is_empty() && !input.ends_with(char::is_whitespace) {
                        input.push(' ');
                    }
                    input.push_str(&text.split_whitespace().collect::<Vec<_>>().join(" "));
                } else {
                    dir.push_str(text)
                }
            }
            Mode::Search => self.search.push_str(text),
            Mode::Normal => {
                // Pasting magnets or paths straight into the list opens the add box with them.
                self.open_add(text.split_whitespace().collect::<Vec<_>>().join(" "));
            }
            _ => {}
        }
    }

    fn open_add(&mut self, input: String) {
        self.suggestions = recent_torrent_files();
        self.mode = Mode::Add { input, dir: self.s.config.download_dir.display().to_string(), field: 0, pick: None };
    }

    fn on_key(&mut self, k: KeyEvent) {
        let ctrl = k.modifiers.contains(KeyModifiers::CONTROL);
        if ctrl && k.code == KeyCode::Char('c') {
            self.quit = true;
            return;
        }
        match std::mem::replace(&mut self.mode, Mode::Normal) {
            Mode::Normal => self.key_normal(k),
            Mode::Help | Mode::Magnet(_) => {}
            Mode::Search => match k.code {
                KeyCode::Enter => {}
                KeyCode::Esc => self.search.clear(),
                code => {
                    edit(&mut self.search, code, ctrl);
                    self.mode = Mode::Search;
                }
            },
            Mode::Confirm { ih, name, delete } => match k.code {
                KeyCode::Char('y') | KeyCode::Char('Y') => {
                    let s = self.s.clone();
                    self.rt.block_on(s.remove(&ih, delete));
                    self.info(if delete { format!("Removed {name} and deleted its files") } else { format!("Removed {name}") });
                }
                KeyCode::Char('n') | KeyCode::Esc | KeyCode::Char('q') => {}
                _ => self.mode = Mode::Confirm { ih, name, delete },
            },
            Mode::Add { mut input, mut dir, mut field, mut pick } => {
                match k.code {
                    KeyCode::Esc => return,
                    KeyCode::Enter => {
                        if input.trim().is_empty() {
                            self.mode = Mode::Add { input, dir, field, pick };
                            return;
                        }
                        let target = if dir.trim().is_empty() { None } else { Some(expand_tilde(dir.trim())) };
                        let (added, errors) = self.s.add_many(&input, target);
                        match (added.len(), errors.len()) {
                            (0, _) => {
                                self.error(errors.join("; "));
                                self.mode = Mode::Add { input, dir, field, pick };
                                return;
                            }
                            (1, 0) => self.info("Added"),
                            (n, 0) => self.info(format!("Added {n} torrents")),
                            (n, e) => self.error(format!("Added {n}, {e} failed: {}", errors.join("; "))),
                        }
                        self.selected_hash = added.last().copied();
                        self.filter = Filter::All;
                        self.search.clear();
                        return;
                    }
                    KeyCode::Tab | KeyCode::BackTab => field = 1 - field,
                    KeyCode::Down if field == 0 && !self.suggestions.is_empty() => {
                        let p = pick.map_or(0, |p| (p + 1).min(self.suggestions.len() - 1));
                        pick = Some(p);
                        input = self.suggestions[p].display().to_string();
                    }
                    KeyCode::Up if field == 0 && !self.suggestions.is_empty() => {
                        let p = pick.map_or(0, |p| p.saturating_sub(1));
                        pick = Some(p);
                        input = self.suggestions[p].display().to_string();
                    }
                    code => {
                        let text = if field == 0 { &mut input } else { &mut dir };
                        edit(text, code, ctrl);
                    }
                }
                self.mode = Mode::Add { input, dir, field, pick };
            }
            Mode::Limits { mut down, mut up, mut field } => {
                match k.code {
                    KeyCode::Esc => return,
                    KeyCode::Enter => {
                        let parse = |s: &str| s.trim().parse::<u64>().ok().map(|n| n * 1024);
                        match (parse(&down).or(down.trim().is_empty().then_some(0)), parse(&up).or(up.trim().is_empty().then_some(0))) {
                            (Some(d), Some(u)) => {
                                self.s.set_limits(d, u);
                                self.info("Speed limits updated");
                                return;
                            }
                            _ => self.error("Limits must be whole numbers of KiB/s (0 = unlimited)"),
                        }
                    }
                    KeyCode::Tab | KeyCode::BackTab | KeyCode::Up | KeyCode::Down => field = 1 - field,
                    code => {
                        let text = if field == 0 { &mut down } else { &mut up };
                        if let KeyCode::Char(c) = code {
                            if c.is_ascii_digit() && text.len() < 9 {
                                text.push(c);
                            }
                        } else {
                            edit(text, code, ctrl);
                        }
                    }
                }
                self.mode = Mode::Limits { down, up, field };
            }
        }
    }

    fn key_normal(&mut self, k: KeyEvent) {
        let sel = self.selected().cloned();
        if self.file_focus {
            let nfiles = sel.as_ref().map_or(0, |s| s.files.len());
            match k.code {
                KeyCode::Esc | KeyCode::Enter | KeyCode::Char('f') => self.file_focus = false,
                KeyCode::Up | KeyCode::Char('k') => self.file_cursor = self.file_cursor.saturating_sub(1),
                KeyCode::Down | KeyCode::Char('j') => self.file_cursor = (self.file_cursor + 1).min(nfiles.saturating_sub(1)),
                KeyCode::PageUp => self.file_cursor = self.file_cursor.saturating_sub(10),
                KeyCode::PageDown => self.file_cursor = (self.file_cursor + 10).min(nfiles.saturating_sub(1)),
                KeyCode::Char(' ') => {
                    if let Some(s) = &sel {
                        if let Some(f) = s.files.get(self.file_cursor) {
                            self.s.set_file_wanted(&s.info_hash, self.file_cursor, !f.wanted);
                        }
                    }
                }
                KeyCode::Char('q') => self.quit = true,
                _ => {}
            }
            return;
        }
        let n = self.snaps.len();
        let cur = self.table.selected().unwrap_or(0);
        match k.code {
            KeyCode::Char('q') => self.quit = true,
            KeyCode::Char('?') | KeyCode::F(1) => self.mode = Mode::Help,
            KeyCode::Up | KeyCode::Char('k') => self.select_index(cur.saturating_sub(1)),
            KeyCode::Down | KeyCode::Char('j') => self.select_index((cur + 1).min(n.saturating_sub(1))),
            KeyCode::Home | KeyCode::Char('g') => self.select_index(0),
            KeyCode::End | KeyCode::Char('G') => self.select_index(n.saturating_sub(1)),
            KeyCode::Char('v') => {
                self.filter = self.filter.next();
                self.info(format!("Showing {} torrents", self.filter.label()));
            }
            KeyCode::Char('/') => self.mode = Mode::Search,
            KeyCode::Esc if !self.search.is_empty() || self.filter != Filter::All => {
                self.search.clear();
                self.filter = Filter::All;
            }
            KeyCode::Tab | KeyCode::Right => {
                self.tab = (self.tab + 1) % TABS.len();
                self.detail_scroll = 0;
            }
            KeyCode::BackTab | KeyCode::Left => {
                self.tab = (self.tab + TABS.len() - 1) % TABS.len();
                self.detail_scroll = 0;
            }
            KeyCode::Char(c @ '1'..='4') => {
                self.tab = c as usize - '1' as usize;
                self.detail_scroll = 0;
            }
            KeyCode::PageDown | KeyCode::Char(']') => self.detail_scroll += 5,
            KeyCode::PageUp | KeyCode::Char('[') => self.detail_scroll = self.detail_scroll.saturating_sub(5),
            KeyCode::Char('a') | KeyCode::Char('o') => self.open_add(String::new()),
            KeyCode::Char('m') => {
                if let Some(s) = sel {
                    self.mode = Mode::Magnet(s.magnet.clone());
                }
            }
            KeyCode::Char('l') => {
                let (d, u) = self.s.limits();
                let show = |v: u64| if v == 0 { String::new() } else { (v / 1024).to_string() };
                self.mode = Mode::Limits { down: show(d), up: show(u), field: 0 };
            }
            KeyCode::Char('p') | KeyCode::Char(' ') => {
                if let Some(s) = sel {
                    if matches!(s.state, State::Paused | State::Error) {
                        self.s.resume(&s.info_hash);
                        self.info(format!("Resumed {}", s.name));
                    } else {
                        self.s.pause(&s.info_hash);
                        self.info(format!("Paused {}", s.name));
                    }
                }
            }
            KeyCode::Char('P') => {
                let all_paused = self.snaps.iter().all(|s| s.state == State::Paused);
                for s in &self.snaps {
                    if all_paused { self.s.resume(&s.info_hash) } else { self.s.pause(&s.info_hash) }
                }
                self.info(if all_paused { "Resumed all" } else { "Paused all" });
            }
            KeyCode::Char('+') | KeyCode::Char('=') | KeyCode::Char('-') => {
                if let Some(s) = sel {
                    let up = k.code != KeyCode::Char('-');
                    self.s.move_in_queue(&s.info_hash, if up { -1 } else { 1 });
                }
            }
            KeyCode::Char('F') => {
                if let Some(s) = sel {
                    self.s.set_forced(&s.info_hash, !s.forced);
                    self.info(if s.forced {
                        format!("{} waits for the queue again", s.name)
                    } else {
                        format!("{} starts now, ignoring the queue", s.name)
                    });
                }
            }
            KeyCode::Char('S') => {
                if let Some(s) = sel {
                    self.s.set_sequential(&s.info_hash, !s.sequential);
                    self.info(if s.sequential {
                        format!("{}: rarest pieces first (normal)", s.name)
                    } else {
                        format!("{}: downloading in order, start to end", s.name)
                    });
                }
            }
            KeyCode::Char('r') => {
                if let Some(s) = sel {
                    if s.has_metadata {
                        self.s.recheck(&s.info_hash);
                        self.info(format!("Checking {}", s.name));
                    }
                }
            }
            KeyCode::Char('d') | KeyCode::Delete => {
                if let Some(s) = sel {
                    self.mode = Mode::Confirm { ih: s.info_hash, name: s.name.clone(), delete: false };
                }
            }
            KeyCode::Char('D') => {
                if let Some(s) = sel {
                    self.mode = Mode::Confirm { ih: s.info_hash, name: s.name.clone(), delete: true };
                }
            }
            KeyCode::Enter | KeyCode::Char('f') => {
                if sel.is_some_and(|s| !s.files.is_empty()) {
                    self.tab = 2;
                    self.file_focus = true;
                }
            }
            _ => {}
        }
    }

    // ------------------------------------------------------------ drawing

    fn draw(&mut self, f: &mut Frame) {
        let [header, list, detail, msg, footer] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Percentage(45),
            Constraint::Min(8),
            Constraint::Length(1),
            Constraint::Length(1),
        ])
        .areas(f.area());
        self.draw_header(f, header);
        self.draw_list(f, list);
        self.draw_detail(f, detail);
        if let Some((m, _, err)) = &self.message {
            let style = if *err { Style::new().fg(Color::Red).bold() } else { Style::new().fg(Color::Green) };
            f.render_widget(Paragraph::new(Span::styled(format!(" {m}"), style)), msg);
        } else if let Some(note) = update_note(&self.s.updater.status()) {
            f.render_widget(Paragraph::new(Span::styled(format!(" {note}"), Style::new().fg(Color::Yellow))), msg);
        }
        self.draw_footer(f, footer);
        match &self.mode {
            Mode::Normal | Mode::Search => {}
            Mode::Help => draw_help(f),
            Mode::Magnet(m) => draw_magnet(f, m),
            Mode::Confirm { name, delete, .. } => draw_confirm(f, name, *delete),
            Mode::Add { input, dir, field, pick } => self.draw_add(f, input, dir, *field, *pick),
            Mode::Limits { down, up, field } => draw_limits(f, down, up, *field),
        }
    }

    fn draw_header(&self, f: &mut Frame, area: Rect) {
        let down: u64 = self.snaps.iter().map(|s| s.down_rate).sum();
        let up: u64 = self.snaps.iter().map(|s| s.up_rate).sum();
        let (dl, ul) = self.s.limits();
        let lim = |v: u64| if v == 0 { String::new() } else { format!(" (max {}/s)", size(v)) };
        let mut spans = vec![
            Span::styled(" fasT ", Style::new().fg(Color::Black).bg(ACCENT).bold()),
            Span::raw("  "),
            Span::styled("↓ ", Style::new().fg(Color::Cyan)),
            Span::raw(format!("{}{}", if down == 0 { "0 B/s".into() } else { rate(down) }, lim(dl))),
            Span::raw("   "),
            Span::styled("↑ ", Style::new().fg(Color::Green)),
            Span::raw(format!("{}{}", if up == 0 { "0 B/s".into() } else { rate(up) }, lim(ul))),
        ];
        let count = |st: State| self.all.iter().filter(|s| s.state == st).count();
        let mut parts = vec![];
        for (st, word) in [
            (State::Downloading, "downloading"),
            (State::Seeding, "seeding"),
            (State::Queued, "queued"),
            (State::Checking, "checking"),
            (State::Paused, "paused"),
            (State::Error, "errors"),
        ] {
            let n = count(st);
            if n > 0 {
                parts.push(format!("{n} {word}"));
            }
        }
        if !parts.is_empty() {
            spans.push(Span::styled(format!("   {}", parts.join(", ")), Style::new().fg(Color::Gray)));
        }
        let (c, max) = self.s.connections();
        spans.push(Span::styled(format!("   peers {c}/{max}"), Style::new().fg(Color::DarkGray)));
        if let Some(n) = self.s.dht_nodes() {
            spans.push(Span::styled(format!("   DHT {n}"), Style::new().fg(Color::DarkGray)));
        }
        match self.s.port_status() {
            Some((text, open)) => {
                let short = if open { "open".to_string() } else { text.split(" (").next().unwrap_or("").to_string() };
                let color = if open { Color::Green } else { Color::Yellow };
                spans.push(Span::styled(format!("   port {} ", self.s.port), Style::new().fg(Color::DarkGray)));
                spans.push(Span::styled(short, Style::new().fg(color)));
            }
            None => spans.push(Span::styled(format!("   port {}", self.s.port), Style::new().fg(Color::DarkGray))),
        }
        f.render_widget(Paragraph::new(Line::from(spans)), area);
    }

    fn draw_list(&mut self, f: &mut Frame, area: Rect) {
        let mut title = if self.snaps.len() == self.all.len() {
            format!(" Torrents ({}) ", self.all.len())
        } else {
            format!(" Torrents ({} of {}) ", self.snaps.len(), self.all.len())
        };
        if self.filter != Filter::All {
            title.push_str(&format!("[{}] ", self.filter.label()));
        }
        if !self.search.is_empty() || matches!(self.mode, Mode::Search) {
            title.push_str(&format!("/{}{} ", self.search, if matches!(self.mode, Mode::Search) { "▏" } else { "" }));
        }
        let block = Block::bordered()
            .title(Line::from(title).bold())
            .border_style(Style::new().fg(if self.file_focus { Color::DarkGray } else { ACCENT }));
        if self.snaps.is_empty() && !self.all.is_empty() {
            let msg = Line::from("No torrents match. Press esc to show all.").centered();
            f.render_widget(Paragraph::new(vec![Line::raw(""), msg]).block(block), area);
            return;
        }
        if self.snaps.is_empty() {
            let text = Text::from(vec![
                Line::raw(""),
                Line::from("No torrents yet.").centered(),
                Line::from(vec![
                    Span::raw("Press "),
                    Span::styled("a", Style::new().fg(ACCENT).bold()),
                    Span::raw(" to add a .torrent file or magnet link, or just paste a magnet link here."),
                ])
                .centered(),
            ]);
            f.render_widget(Paragraph::new(text).block(block), area);
            return;
        }
        let bar_w = 14usize;
        // Place in the download queue, counted over all torrents (not just the filtered ones).
        let queue_pos: std::collections::HashMap<crate::metainfo::Hash, usize> = self
            .all
            .iter()
            .filter(|s| s.state == State::Queued)
            .enumerate()
            .map(|(n, s)| (s.info_hash, n + 1))
            .collect();
        let rows: Vec<Row> = self
            .snaps
            .iter()
            .map(|s| {
                let p = match s.state {
                    State::Checking => s.check_progress,
                    State::Metadata => s.metadata_progress,
                    _ => s.progress(),
                };
                let filled = ((p * bar_w as f64).round() as usize).min(bar_w);
                let color = state_color(s.state);
                let progress = Line::from(vec![
                    Span::styled("━".repeat(filled), Style::new().fg(color)),
                    Span::styled("━".repeat(bar_w - filled), Style::new().fg(Color::DarkGray)),
                    Span::raw(format!(" {:>5.1}%", p * 100.0)),
                ]);
                let status = match s.state {
                    State::Queued => match queue_pos.get(&s.info_hash) {
                        Some(n) => format!("Queued #{n}"),
                        None => "Queued".to_string(),
                    },
                    State::Downloading if s.forced && s.down_rate > 0 => "Forced".to_string(),
                    State::Checking if s.check_queued => "Check queued".to_string(),
                    State::Downloading if s.peers == 0 && s.down_rate == 0 => "Searching".to_string(),
                    State::Downloading if s.down_rate == 0 => "Stalled".to_string(),
                    st => st.label().to_string(),
                };
                let eta = match s.state {
                    State::Downloading => s.eta().map(duration).unwrap_or_else(|| "∞".into()),
                    _ => String::new(),
                };
                Row::new(vec![
                    Cell::from(s.name.clone()),
                    Cell::from(if s.has_metadata { size(s.total) } else { "?".into() }),
                    Cell::from(progress),
                    Cell::from(Span::styled(status, Style::new().fg(color))),
                    Cell::from(Span::styled(rate(s.down_rate), Style::new().fg(Color::Cyan))),
                    Cell::from(Span::styled(rate(s.up_rate), Style::new().fg(Color::Green))),
                    Cell::from(format!("{}/{}", s.seeds, s.peers)),
                    Cell::from(eta),
                    Cell::from(format!("{:.2}", s.ratio())),
                ])
            })
            .collect();
        let header = Row::new(["Name", "Size", "Progress", "Status", "Down", "Up", "Seeds/Peers", "ETA", "Ratio"])
            .style(Style::new().fg(Color::Gray).add_modifier(Modifier::BOLD))
            .bottom_margin(0);
        let widths = [
            Constraint::Fill(1),
            Constraint::Length(10),
            Constraint::Length(bar_w as u16 + 7),
            Constraint::Length(11),
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Length(11),
            Constraint::Length(8),
            Constraint::Length(5),
        ];
        let table = Table::new(rows, widths)
            .header(header)
            .block(block)
            .column_spacing(1)
            .row_highlight_style(Style::new().bg(Color::Rgb(40, 50, 70)).add_modifier(Modifier::BOLD))
            .highlight_symbol("▌");
        f.render_stateful_widget(table, area, &mut self.table);
    }

    fn draw_detail(&mut self, f: &mut Frame, area: Rect) {
        let block = Block::bordered().border_style(Style::new().fg(if self.file_focus { ACCENT } else { Color::DarkGray }));
        let inner = block.inner(area);
        f.render_widget(block, area);
        let [tabs_area, body] = Layout::vertical([Constraint::Length(1), Constraint::Min(1)]).areas(inner);
        let tabs = Tabs::new(TABS.iter().enumerate().map(|(i, t)| format!("{} {t}", i + 1)))
            .select(self.tab)
            .style(Style::new().fg(Color::Gray))
            .highlight_style(Style::new().fg(ACCENT).bold().underlined())
            .divider("│");
        f.render_widget(tabs, tabs_area);
        let Some(s) = self.selected().cloned() else { return };
        match self.tab {
            0 => self.draw_general(f, body, &s),
            1 => self.draw_peers(f, body, &s),
            2 => self.draw_files(f, body, &s),
            _ => self.draw_trackers(f, body, &s),
        }
    }

    fn draw_general(&self, f: &mut Frame, area: Rect, s: &Snapshot) {
        let label = |t: &str| Span::styled(format!("{t:<12}"), Style::new().fg(Color::DarkGray));
        let mut lines = vec![];
        lines.push(Line::from(vec![label("Name"), Span::raw(s.name.clone()).bold()]));
        let mut status = vec![label("Status"), Span::styled(s.state.label(), Style::new().fg(state_color(s.state)))];
        if let Some(e) = &s.error {
            status.push(Span::styled(format!("  {e}"), Style::new().fg(Color::Red)));
        }
        if s.state == State::Metadata {
            status.push(Span::raw(format!(
                "  asking peers for the torrent's file list ({:.0}%)",
                s.metadata_progress * 100.0
            )));
        }
        if s.state == State::Checking {
            if s.check_queued {
                status.push(Span::raw("  waiting for another torrent's check to finish"));
            } else {
                status.push(Span::raw(format!("  verifying existing data ({:.1}%)", s.check_progress * 100.0)));
            }
        }
        if s.state == State::Queued {
            status.push(Span::raw("  waiting for a download slot (max_active_downloads in the config; F starts it now)"));
        }
        lines.push(Line::from(status));
        if s.forced || s.sequential {
            let mut m = vec![];
            if s.forced {
                m.push("force started (ignores the queue)");
            }
            if s.sequential {
                m.push("sequential (pieces in order)");
            }
            lines.push(Line::from(vec![label("Mode"), Span::raw(m.join(", "))]));
        }
        if s.has_metadata {
            let mut l = format!("{}  ({} files)", size(s.total), s.files.len());
            if s.wanted != s.total {
                l.push_str(&format!(", {} selected", size(s.wanted)));
            }
            lines.push(Line::from(vec![label("Size"), Span::raw(l)]));
            lines.push(Line::from(vec![
                label("Pieces"),
                Span::raw(format!("{} of {} × {}", s.pieces_done, s.num_pieces, size(s.piece_length as u64))),
            ]));
        }
        lines.push(Line::from(vec![
            label("Transferred"),
            Span::styled("↓ ", Style::new().fg(Color::Cyan)),
            Span::raw(size(s.downloaded)),
            Span::styled("   ↑ ", Style::new().fg(Color::Green)),
            Span::raw(size(s.uploaded)),
            Span::raw(format!("   ratio {:.2}", s.ratio())),
        ]));
        lines.push(Line::from(vec![
            label("Speed"),
            Span::styled("↓ ", Style::new().fg(Color::Cyan)),
            Span::raw(rate(s.down_rate)),
            Span::styled("   ↑ ", Style::new().fg(Color::Green)),
            Span::raw(rate(s.up_rate)),
            Span::raw(match s.eta() {
                Some(e) if s.state == State::Downloading => format!("   {} left", duration(e)),
                _ => String::new(),
            }),
        ]));
        lines.push(Line::from(vec![
            label("Peers"),
            Span::raw(format!(
                "{} connected ({} seeds), {} connecting, {} known  [DHT {}, PEX {}]",
                s.peers, s.seeds, s.connecting, s.known_peers, s.dht_peers, s.pex_peers
            )),
        ]));
        if s.web_seeds > 0 {
            lines.push(Line::from(vec![label("Web seeds"), Span::raw(format!("{} HTTP mirrors (shown in the Peers tab)", s.web_seeds))]));
        }
        if let Some((text, open)) = self.s.port_status() {
            let color = if open { Color::Green } else { Color::Yellow };
            lines.push(Line::from(vec![label("Port"), Span::styled(format!("{} {text}", self.s.port), Style::new().fg(color))]));
        }
        lines.push(Line::from(vec![label("Save to"), Span::raw(s.save_dir.display().to_string())]));
        lines.push(Line::from(vec![label("Added"), Span::raw(ago(s.added))]));
        lines.push(Line::from(vec![
            label("Info hash"),
            Span::raw(hex(&s.info_hash)),
            Span::styled(if s.private { "  private torrent" } else { "" }, Style::new().fg(Color::Yellow)),
        ]));
        let w = area.width.saturating_sub(13) as usize;
        let magnet = if s.magnet.chars().count() > w {
            s.magnet.chars().take(w.saturating_sub(12)).collect::<String>() + "… (m: show)"
        } else {
            s.magnet.clone()
        };
        lines.push(Line::from(vec![label("Magnet"), Span::styled(magnet, Style::new().fg(Color::DarkGray))]));
        if !s.piece_map.is_empty() {
            let w = area.width.saturating_sub(13) as usize;
            let mut cells = vec![];
            for c in 0..w {
                let a = c * s.piece_map.len() / w.max(1);
                let b = (((c + 1) * s.piece_map.len()) / w.max(1)).max(a + 1).min(s.piece_map.len());
                let v: f32 = s.piece_map[a..b].iter().sum::<f32>() / (b - a) as f32;
                cells.push(match v {
                    v if v >= 0.999 => '█',
                    v if v >= 0.66 => '▓',
                    v if v >= 0.33 => '▒',
                    v if v > 0.0 => '░',
                    _ => '·',
                });
            }
            lines.push(Line::from(vec![
                label("Pieces map"),
                Span::styled(cells.into_iter().collect::<String>(), Style::new().fg(state_color(s.state))),
            ]));
        }
        let p = Paragraph::new(lines).wrap(Wrap { trim: false }).scroll((self.detail_scroll as u16, 0));
        f.render_widget(p, area);
    }

    fn draw_peers(&self, f: &mut Frame, area: Rect, s: &Snapshot) {
        if s.peer_list.is_empty() {
            f.render_widget(Paragraph::new(Span::styled(" No peers connected yet.", Style::new().fg(Color::DarkGray))), area);
            return;
        }
        let geo = self.s.live().peer_info.then(|| self.s.geo());
        let addr_width = s.peer_list.iter().map(|p| p.addr.len()).max().unwrap_or(7).clamp(7, 47) as u16;
        let rows: Vec<Row> = s
            .peer_list
            .iter()
            .skip(self.detail_scroll)
            .map(|p| {
                let place = geo.as_ref().and_then(|g| g.lookup_addr(&p.addr));
                let place = place.map(|g| format!("{:2} {}", g.code, g.network)).unwrap_or_default();
                Row::new(vec![
                    Cell::from(p.addr.clone()),
                    Cell::from(Span::styled(place.trim().to_string(), Style::new().fg(Color::Gray))),
                    Cell::from(p.client.clone()),
                    Cell::from(p.flags.clone()),
                    Cell::from(format!("{:>5.1}%", p.progress * 100.0)),
                    Cell::from(Span::styled(rate(p.down_rate), Style::new().fg(Color::Cyan))),
                    Cell::from(Span::styled(rate(p.up_rate), Style::new().fg(Color::Green))),
                    Cell::from(size(p.downloaded)),
                    Cell::from(size(p.uploaded)),
                ])
            })
            .collect();
        let header = Row::new(["Address", "Where", "Client", "Flags", "Has", "Down", "Up", "Got", "Sent"]).style(Style::new().fg(Color::Gray).bold());
        let widths = [
            Constraint::Length(addr_width),
            Constraint::Fill(1),
            Constraint::Fill(1),
            Constraint::Length(6),
            Constraint::Length(7),
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Length(10),
            Constraint::Length(10),
        ];
        f.render_widget(Table::new(rows, widths).header(header), area);
    }

    fn draw_files(&mut self, f: &mut Frame, area: Rect, s: &Snapshot) {
        if s.files.is_empty() {
            f.render_widget(
                Paragraph::new(Span::styled(" The file list arrives once peers send the torrent's metadata.", Style::new().fg(Color::DarkGray))),
                area,
            );
            return;
        }
        self.file_cursor = self.file_cursor.min(s.files.len() - 1);
        let rows: Vec<Row> = s
            .files
            .iter()
            .enumerate()
            .map(|(i, file)| {
                let p = if file.size == 0 { 1.0 } else { file.done as f64 / file.size as f64 };
                let mark = if file.wanted { "[x]" } else { "[ ]" };
                let style = if file.wanted { Style::new() } else { Style::new().fg(Color::DarkGray) };
                let row = Row::new(vec![
                    Cell::from(mark),
                    Cell::from(file.path.clone()),
                    Cell::from(size(file.size)),
                    Cell::from(format!("{:>5.1}%", p * 100.0)),
                ])
                .style(style);
                if self.file_focus && i == self.file_cursor { row.style(Style::new().bg(Color::Rgb(40, 50, 70)).bold()) } else { row }
            })
            .collect();
        let header = Row::new(["Get", "File", "Size", "Done"]).style(Style::new().fg(Color::Gray).bold());
        let widths = [Constraint::Length(4), Constraint::Fill(1), Constraint::Length(10), Constraint::Length(7)];
        let mut st = TableState::default().with_selected(self.file_focus.then_some(self.file_cursor));
        let hint = if self.file_focus { "space: download or skip file   esc: back" } else { "enter: choose which files to download" };
        let [table_area, hint_area] = Layout::vertical([Constraint::Min(1), Constraint::Length(1)]).areas(area);
        f.render_stateful_widget(Table::new(rows, widths).header(header), table_area, &mut st);
        f.render_widget(Paragraph::new(Span::styled(format!(" {hint}"), Style::new().fg(Color::DarkGray))), hint_area);
    }

    fn draw_trackers(&self, f: &mut Frame, area: Rect, s: &Snapshot) {
        if s.trackers.is_empty() {
            let msg = if s.private { " No trackers." } else { " No trackers. Peers come from the DHT and peer exchange." };
            f.render_widget(Paragraph::new(Span::styled(msg, Style::new().fg(Color::DarkGray))), area);
            return;
        }
        let rows: Vec<Row> = s
            .trackers
            .iter()
            .skip(self.detail_scroll)
            .map(|t| {
                let ok = t.status == "working";
                let opt = |v: Option<u32>| v.map(|n| n.to_string()).unwrap_or_else(|| "-".into());
                Row::new(vec![
                    Cell::from(t.url.clone()),
                    Cell::from(Span::styled(
                        t.status.clone(),
                        Style::new().fg(if ok { Color::Green } else if t.status == "announcing" || t.status == "waiting" { Color::Yellow } else { Color::Red }),
                    )),
                    Cell::from(opt(t.seeders)),
                    Cell::from(opt(t.leechers)),
                    Cell::from(t.peers.to_string()),
                    Cell::from(t.next_in.map(duration).unwrap_or_default()),
                ])
            })
            .collect();
        let header = Row::new(["Tracker", "Status", "Seeds", "Leechers", "Got", "Next"]).style(Style::new().fg(Color::Gray).bold());
        let widths = [
            Constraint::Fill(2),
            Constraint::Fill(1),
            Constraint::Length(6),
            Constraint::Length(9),
            Constraint::Length(5),
            Constraint::Length(8),
        ];
        f.render_widget(Table::new(rows, widths).header(header), area);
    }

    fn draw_footer(&self, f: &mut Frame, area: Rect) {
        let keys: &[(&str, &str)] = if self.file_focus {
            &[("↑↓", "file"), ("space", "get/skip"), ("esc", "back")]
        } else {
            &[
                ("a", "add"),
                ("p", "pause/resume"),
                ("d", "remove"),
                ("D", "remove+delete"),
                ("r", "recheck"),
                ("l", "limits"),
                ("/", "search"),
                ("v", "filter"),
                ("tab", "details"),
                ("?", "help"),
                ("q", "quit"),
            ]
        };
        let mut spans = vec![Span::raw(" ")];
        for (k, d) in keys {
            spans.push(Span::styled(*k, Style::new().fg(Color::Black).bg(Color::Gray)));
            spans.push(Span::styled(format!(" {d}  "), Style::new().fg(Color::Gray)));
        }
        f.render_widget(Paragraph::new(Line::from(spans)), area);
    }

    fn draw_add(&self, f: &mut Frame, input: &str, dir: &str, field: usize, pick: Option<usize>) {
        let area = popup(f.area(), 90, 10 + self.suggestions.len().min(8) as u16);
        f.render_widget(Clear, area);
        let block = Block::bordered().title(" Add torrent ".bold()).border_style(Style::new().fg(ACCENT));
        let inner = block.inner(area);
        f.render_widget(block, area);
        let field_line = |label: &str, text: &str, active: bool| -> Vec<Line<'static>> {
            let style = if active { Style::new().fg(Color::White).bg(Color::Rgb(40, 50, 70)) } else { Style::new().fg(Color::Gray) };
            let w = inner.width.saturating_sub(4) as usize;
            let shown: String = if text.chars().count() > w { text.chars().skip(text.chars().count() - w).collect() } else { text.to_string() };
            vec![
                Line::styled(label.to_string(), Style::new().fg(Color::DarkGray)),
                Line::from(vec![
                    Span::styled(format!(" {shown}"), style),
                    Span::styled(if active { "▏" } else { "" }, Style::new().fg(ACCENT)),
                ]),
            ]
        };
        let mut lines = field_line(".torrent file, magnet link or info hash", input, field == 0);
        lines.extend(field_line("Save to", dir, field == 1));
        if !self.suggestions.is_empty() {
            lines.push(Line::raw(""));
            lines.push(Line::styled("Recent .torrent files (↑↓ to pick)", Style::new().fg(Color::DarkGray)));
            for (i, p) in self.suggestions.iter().take(8).enumerate() {
                let name = p.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
                let style = if pick == Some(i) { Style::new().fg(ACCENT).bold() } else { Style::new().fg(Color::Gray) };
                lines.push(Line::styled(format!("  {name}"), style));
            }
        }
        lines.push(Line::raw(""));
        lines.push(Line::styled(
            "enter: add   tab: switch field   esc: cancel   (several magnets or a folder of .torrent files work too)",
            Style::new().fg(Color::DarkGray),
        ));
        f.render_widget(Paragraph::new(lines), inner);
    }
}

/// The status line between messages: a new version is out, or installed.
fn update_note(st: &crate::update::Status) -> Option<String> {
    use crate::update::{Status, notes_url};
    match st {
        Status::Installed(v) => Some(format!("fasT {v} is installed: quit (q) and start fasT again to use it. What's new: {}", notes_url(*v))),
        Status::Available { version, why: None } => Some(format!("fasT {version} is out: {}", notes_url(*version))),
        Status::Available { version, why: Some(w) } => Some(format!("fasT {version} is out ({}), but {w}", notes_url(*version))),
        _ => None,
    }
}

fn edit(text: &mut String, code: KeyCode, ctrl: bool) {
    match code {
        KeyCode::Char('u') if ctrl => text.clear(),
        KeyCode::Char('w') if ctrl => {
            let t = text.trim_end_matches(|c: char| !c.is_whitespace() && c != '/');
            let t = if t.len() == text.len() { text.trim_end_matches(['/', ' ']) } else { t };
            *text = t.to_string();
        }
        KeyCode::Char(c) if !ctrl => text.push(c),
        KeyCode::Backspace => {
            text.pop();
        }
        _ => {}
    }
}

fn popup(area: Rect, width: u16, height: u16) -> Rect {
    let w = width.min(area.width.saturating_sub(2));
    let h = height.min(area.height.saturating_sub(2));
    Rect { x: area.x + (area.width - w) / 2, y: area.y + (area.height - h) / 2, width: w, height: h }
}

fn draw_confirm(f: &mut Frame, name: &str, delete: bool) {
    let area = popup(f.area(), 70, 7);
    f.render_widget(Clear, area);
    let color = if delete { Color::Red } else { Color::Yellow };
    let block = Block::bordered()
        .title(if delete { " Remove and delete files " } else { " Remove torrent " }.bold())
        .border_style(Style::new().fg(color));
    let lines = vec![
        Line::from(name.to_string()).bold(),
        Line::raw(""),
        Line::from(if delete {
            "This removes it from the list AND deletes the downloaded files."
        } else {
            "This removes it from the list. Downloaded files stay on disk."
        }),
        Line::from(vec![
            Span::styled("y", Style::new().fg(color).bold()),
            Span::raw(" yes    "),
            Span::styled("n", Style::new().bold()),
            Span::raw(" no"),
        ]),
    ];
    f.render_widget(Paragraph::new(lines).block(block).wrap(Wrap { trim: true }), area);
}

fn draw_limits(f: &mut Frame, down: &str, up: &str, field: usize) {
    let area = popup(f.area(), 50, 8);
    f.render_widget(Clear, area);
    let block = Block::bordered().title(" Speed limits ".bold()).border_style(Style::new().fg(ACCENT));
    let row = |label: &str, v: &str, active: bool| {
        let style = if active { Style::new().bg(Color::Rgb(40, 50, 70)) } else { Style::new().fg(Color::Gray) };
        Line::from(vec![
            Span::styled(format!("{label:<10}"), Style::new().fg(Color::DarkGray)),
            Span::styled(format!(" {:<10}", if v.is_empty() { "unlimited" } else { v }), style),
            Span::raw(" KiB/s"),
        ])
    };
    let lines = vec![
        row("Download", down, field == 0),
        row("Upload", up, field == 1),
        Line::raw(""),
        Line::styled("Empty or 0 = unlimited", Style::new().fg(Color::DarkGray)),
        Line::styled("enter: save   tab: switch   esc: cancel", Style::new().fg(Color::DarkGray)),
    ];
    f.render_widget(Paragraph::new(lines).block(block), area);
}

fn draw_magnet(f: &mut Frame, magnet: &str) {
    let width = 100u16.min(f.area().width.saturating_sub(4));
    let rows = (magnet.chars().count() as u16).div_ceil(width.saturating_sub(2).max(1));
    let area = popup(f.area(), width, rows + 4);
    f.render_widget(Clear, area);
    let block = Block::bordered().title(" Magnet link ".bold()).border_style(Style::new().fg(ACCENT));
    let mut lines: Vec<Line> = vec![Line::raw(magnet.to_string())];
    lines.push(Line::styled("select it with the mouse to copy   any key: close", Style::new().fg(Color::DarkGray)));
    f.render_widget(Paragraph::new(lines).block(block).wrap(Wrap { trim: false }), area);
}

fn draw_help(f: &mut Frame) {
    let area = popup(f.area(), 68, 31);
    f.render_widget(Clear, area);
    let block = Block::bordered()
        .title(" Keys ".bold())
        .title_bottom(Line::from(concat!(" fasT ", env!("CARGO_PKG_VERSION"), " by codeminute ")).right_aligned())
        .border_style(Style::new().fg(ACCENT))
        .borders(Borders::ALL);
    let k = |key: &str, what: &str| {
        Line::from(vec![Span::styled(format!("  {key:<14}"), Style::new().fg(ACCENT).bold()), Span::raw(what.to_string())])
    };
    let lines = vec![
        k("a", "add a .torrent file, magnet link or info hash"),
        k("(paste)", "pasting a magnet link opens the add box"),
        k("↑ ↓  j k", "select torrent"),
        k("p  space", "pause or resume the selected torrent"),
        k("P", "pause or resume everything"),
        k("d", "remove from list (keeps files)"),
        k("D", "remove and delete downloaded files"),
        k("r", "recheck the data on disk"),
        k("+  -", "move up or down in the download queue"),
        k("F", "force start: run now, ignoring the queue"),
        k("S", "sequential: download in order (to watch early)"),
        k("l", "set download and upload speed limits"),
        k("m", "show the magnet link"),
        k("/  v", "search by name, cycle filter (esc: show all)"),
        k("tab  1-4", "General, Peers, Files, Trackers"),
        k("enter  f", "choose which files to download"),
        k("[ ]", "scroll the detail pane"),
        k("q  ctrl-c", "quit (downloads resume next time)"),
        Line::raw(""),
        Line::styled("  Peer flags", Style::new().bold()),
        Line::raw("  D downloading from them   d we want data, they choke us"),
        Line::raw("  U uploading to them       u they want data, we choke them"),
        Line::raw("  I they connected to us    S snubbed (stopped sending)"),
        Line::raw("  E encrypted connection    P over uTP (UDP)"),
        Line::raw("  F fasT protocol: compressed, hash-checked blocks"),
        Line::raw("  L extra lanes (connections) to that fasT user"),
        Line::raw(""),
        Line::styled("  Press any key to close", Style::new().fg(Color::DarkGray)),
    ];
    f.render_widget(Paragraph::new(lines).block(block), area);
}

/// .torrent files in ~/Downloads, newest first.
fn recent_torrent_files() -> Vec<PathBuf> {
    let dir = crate::session::home().join("Downloads");
    let Ok(entries) = std::fs::read_dir(dir) else { return vec![] };
    let mut files: Vec<(SystemTime, PathBuf)> = entries
        .flatten()
        .filter(|e| e.path().extension().is_some_and(|x| x.eq_ignore_ascii_case("torrent")))
        .filter_map(|e| Some((e.metadata().ok()?.modified().ok()?, e.path())))
        .collect();
    files.sort_by(|a, b| b.0.cmp(&a.0));
    files.into_iter().take(8).map(|f| f.1).collect()
}
