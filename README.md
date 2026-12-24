# fasT: smart, fast and secure BitTorrent

Made by codeminute. Website and downloads: https://fast.codeminute.dev

A free BitTorrent client for the Linux and Windows desktop, written from scratch in Rust: a GTK4 +
libadwaita window, a terminal version and a command line in one program.

- **Smart**: an Automatic speed preset that puts your download first, compression that gives up
  within three blocks on data that won't shrink, download-in-order, and a stop before the disk fills.
- **Fast**: between fasT users, zstd-compressed transfers (40 MB of text through a 2 MB/s upload in
  4.5 s instead of 22.5 s); seeding 150 torrents idles at about 0.2% of one CPU core.
- **Secure**: a 64-bit hash on every block between fasT users, size limits on everything peers and
  trackers send, no reaching into your home network, chat only after you accept, and no telemetry.

Downloads are built by GitHub Actions from this repository with signed build provenance; see
[Is fasT legit?](https://fast.codeminute.dev/verify.html) for how to check one, and
[SECURITY.md](SECURITY.md) to report a problem.

## Build and run

```
cargo build --release
./target/release/fast                  # open the window
./target/release/fast file.torrent     # open it and add a torrent
./target/release/fast 'magnet:?xt=...' # same, with a magnet link
./target/release/fast tui              # the terminal version
```

Building needs the GTK4 and libadwaita development files (`libgtk-4-dev`,
`libadwaita-1-dev`). Without them, `build-deps/` can hold pkg-config files that point
at the system's runtime libraries; `.cargo/config.toml` uses it when present.

### Windows, and the downloads to share

`packaging/dist.sh [DIR]` builds both and writes `fasT-<version>-linux-x86_64.tar.gz`
and `fasT-<version>-windows-x64.zip` (default `~/Desktop/fasT`). The Windows build is
cross-compiled here: it needs `rustup target add x86_64-pc-windows-gnu`, mingw-w64, and
MSYS2's ucrt64 GTK 4 + libadwaita packages unpacked in `build-deps/win/sysroot`
(`packaging/windows/fetch-gtk.py` downloads them and checks their SHA-256 sums). The zip holds
`fasT.exe` (the window, no console), `fast-cli.exe` (the same program for a terminal),
the GTK DLLs it needs, icons, compiled settings schemas and every license. On Windows,
settings live in `%APPDATA%\fast`, saved torrents in `%LOCALAPPDATA%\fast`, the
single-copy handover uses a named pipe, new data files are sparse, and "Start when I log
in" is a value under the user's `Run` registry key.

Only one copy runs at a time: launching `fast` again (or clicking a magnet link in the
browser) hands the link to the open window and brings it forward. Without a display
(e.g. over SSH) `fast` starts the terminal version instead.

Other commands:

```
fast get <TORRENT|MAGNET|FOLDER>... [-o DIR] [--seed] [--max-active N]
    download without any interface, printing progress; exits when everything is done
fast create <PATH> [-t TRACKER]... [-o FILE] [--private] [--piece-kib N]
    make a .torrent from a file or folder (prints the magnet link too)
fast info <FILE.torrent>
fast speedtest [SECONDS]
    measure your connection (download, then upload) with speed.cloudflare.com
fast --background
    start with the window closed; what "Start when I log in" runs
fast open [MAGNET|FILE]...
    what the desktop runs for magnet links
fast portmap-test [PORT]
    check that the router opens a port (NAT-PMP / UPnP), then close it again
fast update [--check]
    install the newest fasT from GitHub now, checked first (--check only says if there is one)
```

## The window

- Add torrents with the Add button (Ctrl+O), by dropping .torrent files or magnet links
  onto the window, or by pasting (Ctrl+V in the list). A magnet link on the clipboard is
  offered when the window comes forward.
- Sidebar filters (downloading, seeding, queued, paused, errors), search (Ctrl+F or just
  start typing).
- Right-click a torrent: pause/resume, force start, download in order, move in the queue,
  open, open folder, copy magnet link, verify data, move the files somewhere else, its own
  speed limit, add trackers, remove (with or without the files). Several can be selected
  at once. Space pauses/resumes, Delete removes.
- Details below the list: General (with a piece map), Peers (with each peer's country
  and network), Files (choose which to download), Trackers, Speed (a graph of the last
  5 minutes), Chat (with other fasT users on that torrent). The tab you had open is
  remembered.
- Create Torrent (Ctrl+Shift+N) makes a .torrent from a file or folder and starts seeding
  it. Statistics (Ctrl+I) shows this session and all-time totals, and what the fasT
  protocol saved.
- The bottom bar holds the speed preset, the speed limits and the alternative limits
  switch; everything else is in Preferences (Ctrl+,). Download and speed settings apply at
  once; network settings after a restart.

### Speed presets

Enter your plan's speeds in Preferences, Speed (or press Measure, which runs a 20 second
test against speed.cloudflare.com, only when you press it), then pick a preset:

| preset | does |
| --- | --- |
| Automatic | download first: watches the speed every few seconds and raises connections, peers per torrent and downloads at once until the line is full; keeps upload just under the line so it never chokes the download |
| Maximum | the whole connection: no download limit, 2,000 connections, many upload slots |
| Balanced | about 85% down and 75% up, room for browsing, games and calls |
| Light | about 40% down and 20% up and few connections, for running in the background |
| Custom | your own numbers; changing any limit or connection setting switches to it |

### Peer country and network

The Peers tab shows each peer's country (with its flag) and the network it is on,
usually its ISP. The data comes from DB-IP's free databases (IP data by
[DB-IP](https://db-ip.com), CC BY 4.0), which fasT downloads about once a month (about
10 MB) into `~/.local/share/fast/geo`. Lookups happen on this computer; peer addresses
are never sent anywhere. Turn it off in Preferences, Network (`peer_info = no`), and
nothing is downloaded.

### The fasT protocol

When two fasT clients meet, they talk a little more than plain BitTorrent. It rides on
the standard extension protocol (BEP 10) under the name `fasT`, so other clients never
see it and work with fasT exactly as before.

- Every block between fasT peers carries a 64-bit hash (XXH3, seeded with the block's
  place in the torrent), checked the moment it arrives. Damage is caught at once and pinned
  on one block, before the piece is assembled; the .torrent's piece hashes are still
  checked as always.
- Blocks are compressed with zstd. Each connection keeps one compression stream, so a
  block is compressed against everything sent before it on that connection (up to 1 MiB
  back), while blocks still travel one by one, each hashed on its own. On real files sent
  in a shuffled piece order that is about twice as good as compressing blocks one at a
  time: text 8.6 times smaller instead of 4.2, program libraries 9.7 instead of 4.4. At a
  2 MB/s upload limit, 40 MB of either arrived in 4.5 seconds instead of 22.5.
- The slower the upload limit, the harder it squeezes (zstd level 3 normally, 6 at 8 MiB/s
  or less, 9 at 1 MiB/s or less), since CPU is cheap next to a slow line. Data that doesn't
  compress (video, archives) is noticed after three blocks and sent as it is, checking
  again now and then.
- Lanes: when one or two fasT users carry most of a download, fasT opens up to three extra
  TCP connections to them (`"lanes": 3` in the offer). One connection slows to a crawl when
  the path drops even a few packets in ten thousand; blocks spread over several lanes
  don't. On a 14 ms, 0.05% loss test link, 1 GiB took a median of 42.6 s over one
  connection and 7.6 s with lanes (seven runs each). Lanes show as one row flagged `L`; when seeding they share one upload slot.
- Chat messages go ahead of queued blocks at both ends, so a slow download limit doesn't
  hold a message back behind seconds of data.
- Older fasT versions get blocks compressed one at a time; plain BitTorrent clients get
  plain BitTorrent.
- `F` marks fasT peers in the Peers list. Statistics shows how much compression kept off
  the wire and how many blocks were hash-checked.

### Chat

Chat with other fasT users on the same torrent, from its Chat tab. Nobody can write to you
until you accept: one side asks, the other accepts or declines. A request shows up as a
notice in the window (and a desktop notification when the window isn't in front).

- Your messages go to everyone on that torrent you are chatting with, and you see what
  they write. Nothing is passed along to people who never agreed to talk with each other.
- Profiles: before you answer, "See Who" (on the request notice, or the person button in
  the Chat tab) shows who is asking. Their part is a name and a line about themselves
  (`chat_name`, `chat_about`, set in Preferences, Network), sent only with a chat request
  or an acceptance. fasT's part is what it checks itself: address, country and network,
  client, how much of the torrent they have, how long they've been connected, what you
  have traded and whether the connection is encrypted. Names always appear with the
  sender's address, so nobody can pass for someone else.
- Turning a request down means that address can't ask again for 10 minutes. Messages are
  plain text, at most 500 characters, and rate limited.
- Chats are kept only in memory and are gone when fasT quits. Finishing a download doesn't
  end a chat. Switching chat off (Preferences, Network, or `chat = no`) ends every chat
  and turns down requests. Only the window offers chat; `fast tui` and `fast get` turn
  every request down.

### Alternative limits

A slower set of limits, switched from the bottom bar or on a schedule (hours and days,
e.g. 9 to 17 on weekdays).

### Updates

About a minute after the window or the terminal version starts, and then once a day, fasT
asks GitHub whether a newer release is out (`fast get` never asks). What happens next is
the `updates` setting (Preferences, General, or the config file):

- `auto` (the default): fasT downloads the file for your system and checks it two ways
  before it goes anywhere. Its SHA-256 must be the one in the release's SHA256SUMS.txt,
  and GitHub's build provenance for exactly that SHA-256 must say fasT's release workflow
  built it from this repository at that version's tag. The new program is also started
  once with `--version` and has to answer as that version. Then it replaces the old one,
  and a bar in the window offers Restart; nothing restarts on its own.
- `notify`: only a bar saying the new version is out, with a link to its release notes.
- `off`: fasT never asks.

Only real releases count: never a draft, a test version or an older version. Downloads
come only over HTTPS from github.com, api.github.com and GitHub's download storage, with
size limits. A copy that runs from a cargo `target/` folder or sits in a folder it can't
write to never replaces itself; it only says that a new version is out. The request
carries a plain `fasT/<version>` user agent and nothing about you.

### Folders and running in the background

- Move finished downloads to: completed downloads move there and keep seeding.
- Watch folder: .torrent files saved there are added and renamed to `.torrent.added`.
- Keep running in the background: closing the window keeps downloading and seeding;
  launching fasT again brings it back, and the main menu quits.
- Start when I log in: adds `~/.config/autostart/app.fast.Fast.desktop`, which starts
  fasT with the window closed.

## Keys in the terminal version

| key | does |
| --- | --- |
| `a` | add a .torrent, magnet link, info hash, several magnets at once, or a folder of .torrent files |
| paste | pasting magnet links into the list opens the add box with them |
| `p` / space | pause or resume; `P` pauses or resumes everything |
| `d` / `D` | remove from the list / remove and delete the files |
| `r` | recheck data on disk |
| `+` / `-` | move up or down in the download queue |
| `F` | force start: run now, ignoring the queue |
| `S` | sequential: download in order, start to end (to watch a video early) |
| `l` | download and upload speed limits (saved to the config) |
| `/` and `v` | search by name, cycle the filter (downloading, seeding, queued...); esc shows all |
| tab, `1`-`4` | General, Peers, Files, Trackers |
| enter / `f` | pick which files to download (space toggles) |
| `m` | show the magnet link |
| `?` | help |

## What it supports

- .torrent files (single and multi-file, v1 and hybrid v1/v2), magnet links
- trackers over HTTP, HTTPS and UDP; DHT (trackerless); peer exchange (PEX)
- metadata exchange, so magnet links work without a .torrent
- web seeds (HTTP mirrors, BEP 19), e.g. Arch Linux torrents download from mirrors alone
- the Fast Extension (BEP 6): a request a peer won't answer is asked elsewhere at once
- uTP hole punching (BEP 55): two peers that both sit behind closed routers can connect
  with the help of a third one connected to both. fasT also passes such calls on for others.
  In very small swarms both sides keep calling each other, which often works without a third
- rarest-first piece picking, endgame mode, tit-for-tat choking with optimistic unchoke
- choosing which files to download, speed limits, private torrents (no DHT or PEX)
- automatic port forwarding through NAT-PMP or UPnP
- uTP (BitTorrent over UDP, BEP 29) on the same port as TCP and the DHT: peers can connect
  either way, and fasT tries uTP as soon as TCP fails, or after 2 seconds without an
  answer (TCP stays first). A stray lost packet doesn't slow it down while the line has
  room (up to 2% loss), but it goes carefully once a queue builds up. uTP's LEDBAT
  congestion control backs off at about 100 ms of queueing delay, so uploads over it leave
  room for games and calls. Lost packets are found through selective acks covering 2,016
  packets, lost resends are sent again without waiting for the timer, and a tail-loss
  probe restarts a connection whose acks went missing. Tested against Transmission's
  libutp; `P` marks uTP peers in the Peers list
- the fasT protocol between fasT clients: compressed, hash-checked blocks and chat (above)
- protocol encryption (MSE/PE, RC4 with a Diffie-Hellman handshake), tested against
  qBittorrent, Deluge and rTorrent
- download queue you can reorder, force start, sequential downloading
- stops before filling the disk (`min_free_mib`), pauses at a seeding ratio (`seed_ratio`),
  desktop notification when a download finishes
- resume after restart without rehashing (files are only rechecked if they changed)

Built to handle hundreds of torrents: a shared connection budget split fairly between
active torrents, a download queue (`max_active_downloads`, stalled downloads don't count),
one disk check at a time, capped parallel tracker announces, idle torrents closing their
files, and the open-file limit raised at startup. Seeding 150 torrents idles at about
0.2% of one CPU core and 50 MB of memory.

Not supported (yet): BitTorrent v2-only torrents, IPv6 DHT.

## Security

Everything a peer, tracker or torrent sends is treated as hostile:

- every message, metadata download, compressed block (and its zstd history), HTTP reply
  and uTP buffer has a size limit; bencode nesting is limited; file names from torrents
  can't leave the download folder, and never become executables or links
- torrents can't aim fasT at your local network: web seeds there are refused, trackers
  there must be a plain `…/announce` address, and no redirect leads from the internet
  onto it
- at most 8 unfinished handshakes per address and 128 in all; DHT queries are rate
  limited per address, so fasT can't be used to flood someone else
- chat: nothing arrives before you accept; text is plain (no links or markup), with
  invisible and direction-changing characters removed; requests are rate limited, capped
  and cooled down after a no
- the local control socket and fasT's data folder are yours alone (only your own user's
  programs can hand fasT links)

## Files

- settings: `~/.config/fast/config` (plain `key = value`, created on first run, also
  edited by Preferences; every setting explained in comments: port, download folder,
  connection limits, `max_active_downloads`, speed limits, `encryption`, `seed_ratio`,
  `min_free_mib`, `notify`, `preset`, `line_down_mbit`, `line_up_mbit`, `alt_limits`,
  `alt_down_limit_kib`, `alt_up_limit_kib`, `alt_schedule`, `completed_dir`, `watch_dir`,
  `background`, `peer_info`, `utp`, `chat`, `chat_name`, `chat_about`, `updates`)
- saved torrents, resume data (with per-torrent limits and added trackers), queue order,
  window size and all-time statistics: `~/.local/share/fast/`; the country and network
  databases in `~/.local/share/fast/geo/`

## Layout

| file | what |
| --- | --- |
| `bencode.rs` | bencode encode/decode |
| `metainfo.rs` | .torrent parsing, magnet links, torrent creation |
| `wire.rs` | peer wire messages, handshake, bitfields |
| `peer.rs` | one task per connection, rate limiting |
| `mse.rs` | protocol encryption: RC4, 768-bit Diffie-Hellman, both handshake sides |
| `utp.rs` | uTP: reliable streams over UDP, selective acks, LEDBAT congestion control |
| `punch.rs` | uTP hole punching messages |
| `fastproto.rs` | the fasT protocol: block frames, per-connection zstd streams, XXH3 hashes |
| `chat.rs` | chat between fasT users: lines, requests, limits |
| `torrent.rs` | one task per torrent: picking, choking, metadata, PEX, web seeds, trackers |
| `storage.rs` | piece to file mapping, disk I/O |
| `tracker.rs` | HTTP and UDP tracker announces |
| `dht.rs` | mainline DHT node |
| `portmap.rs` | NAT-PMP and UPnP port mapping |
| `session.rs` | listener, queue, persistence, config, presets and the Automatic tuner |
| `speedtest.rs` | connection speed test (speed.cloudflare.com) |
| `geo.rs` | peer country and network: MaxMind DB reader, DB-IP downloads |
| `gui.rs` | the window (GTK4 + libadwaita) |
| `tui.rs` | the terminal interface |
| `platform.rs` | what differs between Linux and Windows: file I/O, free space, time, autostart |

## License

fasT is free software under the GNU General Public License, version 3 or later (see
`LICENSE`). Made by codeminute.
