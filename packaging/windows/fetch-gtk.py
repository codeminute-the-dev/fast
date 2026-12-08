"""Fetch GTK 4 + libadwaita for the Windows build.

    python3 -I packaging/windows/fetch-gtk.py [--offline]

Downloads MSYS2's ucrt64 package index from repo.msys2.org, works out every
package GTK 4 and libadwaita need, downloads them into build-deps/win/pkgs
(checking each against the index's SHA-256), and unpacks them into
build-deps/win/sysroot. Packages already there and intact are kept.
--offline reuses the index and packages already downloaded.
"""
import hashlib, os, re, shutil, subprocess, sys, urllib.request

REPO = 'https://repo.msys2.org/mingw/ucrt64/'
WANT = ['mingw-w64-ucrt-x86_64-gtk4', 'mingw-w64-ucrt-x86_64-libadwaita']
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
W = os.path.join(root, 'build-deps', 'win')
offline = '--offline' in sys.argv[1:]
os.makedirs(os.path.join(W, 'pkgs'), exist_ok=True)

def fetch(url, dest, limit):
    with urllib.request.urlopen(url, timeout=60) as r, open(dest + '.part', 'wb') as f:
        n = 0
        while chunk := r.read(1 << 16):
            n += len(chunk)
            if n > limit:
                raise SystemExit(f'{url} is bigger than expected')
            f.write(chunk)
    os.replace(dest + '.part', dest)

index = os.path.join(W, 'ucrt64.db')
if not offline:
    print('package index...')
    fetch(REPO + 'ucrt64.db', index, 20 << 20)
dbdir = os.path.join(W, 'db')
shutil.rmtree(dbdir, ignore_errors=True)
os.makedirs(dbdir)
subprocess.run(['tar', '--zstd', '-xf', index, '-C', dbdir], check=True)

pkgs, provides = {}, {}
for d in os.listdir(dbdir):
    sec, cur = None, {}
    for line in open(os.path.join(dbdir, d, 'desc'), encoding='utf-8', errors='replace'):
        line = line.rstrip('\n')
        if line.startswith('%') and line.endswith('%'):
            sec = line.strip('%'); cur[sec] = []
        elif line and sec:
            cur[sec].append(line)
    name = cur['NAME'][0]
    pkgs[name] = cur
    for pv in cur.get('PROVIDES', []):
        provides.setdefault(re.split('[<>=]', pv)[0], name)

def resolve(dep):
    n = re.split('[<>=]', dep)[0]
    return n if n in pkgs else provides.get(n)

seen, stack = [], list(WANT)
while stack:
    n = resolve(stack.pop())
    if n and n not in seen:
        seen.append(n)
        stack.extend(pkgs[n].get('DEPENDS', []))

total = sum(int(pkgs[n]['CSIZE'][0]) for n in seen)
print(f'{len(seen)} packages, {total / 1e6:.1f} MB')
sysroot = os.path.join(W, 'sysroot')
os.makedirs(sysroot, exist_ok=True)
for n in sorted(seen):
    fn, sha = pkgs[n]['FILENAME'][0], pkgs[n]['SHA256SUM'][0]
    dest = os.path.join(W, 'pkgs', fn)
    ok = os.path.exists(dest) and hashlib.sha256(open(dest, 'rb').read()).hexdigest() == sha
    if not ok:
        if offline:
            raise SystemExit(f'missing {fn} (run without --offline)')
        fetch(REPO + fn, dest, int(pkgs[n]['CSIZE'][0]) + 4096)
        if hashlib.sha256(open(dest, 'rb').read()).hexdigest() != sha:
            os.remove(dest)
            raise SystemExit(f'checksum mismatch: {fn}')
    subprocess.run(['tar', '--zstd', '-xf', dest, '-C', sysroot, '--exclude=.PKGINFO', '--exclude=.BUILDINFO',
                    '--exclude=.MTREE', '--exclude=.INSTALL'], check=True)
print('done:', sysroot)
