fasT for Linux (64-bit PC)
==========================
Made by codeminute. https://fast.codeminute.dev
Source code (GPL-3.0): https://github.com/codeminute-the-dev/fast

fasT is a BitTorrent client: a window app, a terminal app and a command line
tool in one program.

Needs GTK 4.14+ and libadwaita 1.5+, which come with Ubuntu 24.04, Debian 13,
Fedora 40 and newer.

Try it without installing:   ./fast
Install it for your user:    ./install.sh
    puts fast in ~/.local/bin, adds fasT to your app menu, and asks whether
    fasT should open magnet links and .torrent files.
Uninstall:                   ./install.sh --remove

On the command line:
    fast get <torrent or magnet>     download without the window
    fast tui                         the terminal version
    fast create <file or folder>     make a .torrent
    fast --help                      everything else

Settings live in ~/.config/fast/config, saved torrents in ~/.local/share/fast.
Licenses of the libraries built into fasT are in the licenses folder.
