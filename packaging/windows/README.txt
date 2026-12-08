fasT for Windows (64-bit)
=========================
Made by codeminute. https://fast.codeminute.dev
Source code (GPL-3.0): https://github.com/codeminute-the-dev/fast

fasT is a BitTorrent client.

fasT.exe        the app: double-click it.
fast-cli.exe    the same program for Command Prompt or PowerShell:
                    fast-cli get <torrent or magnet>    download without the window
                    fast-cli tui                        the terminal version
                    fast-cli create <file or folder>    make a .torrent
                    fast-cli --help                     everything else

Keep everything in this folder together: the .dll files and the share folder
are GTK and libadwaita, the toolkit the window is made with.

The first time fasT runs, Windows Firewall may ask whether it may use the
network. Allow it, or other people can't connect to you.

fasT isn't signed, so Windows may say it's from an unknown publisher. Click
"More info", then "Run anyway".

Settings: %APPDATA%\fast\config
Saved torrents: %LOCALAPPDATA%\fast
Downloads go to your Downloads folder unless you pick another in Preferences.

Licenses of the bundled libraries are in the licenses folder.
