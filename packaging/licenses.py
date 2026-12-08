"""Collect license texts for what a package ships.

licenses.py OUT TARGET [MSYS2_PKG_DIR MSYS2_DB_DIR SHIPPED_ROOT]
Rust crates: every crate built into fasT for TARGET, with its license files.
MSYS2 (Windows): every package that owns a shipped file, with its license
files and a list of names, versions, licenses and source links.
"""
import json, os, shutil, subprocess, sys
out, target = sys.argv[1], sys.argv[2]
os.makedirs(out, exist_ok=True)

meta = json.loads(subprocess.run(['cargo', 'metadata', '--offline', '--format-version', '1', '--filter-platform', target],
                                 capture_output=True, text=True, check=True).stdout)
pkgs = {p['id']: p for p in meta['packages']}
nodes = {n['id']: n for n in meta['resolve']['nodes']}
root = meta['resolve']['root']
used, todo = set(), [root]
while todo:
    i = todo.pop()
    for d in nodes[i]['deps']:
        if any(k['kind'] in (None, 'build') for k in d['dep_kinds']) and d['pkg'] not in used:
            used.add(d['pkg'])
            todo.append(d['pkg'])
rows = []
for i in sorted(used, key=lambda i: pkgs[i]['name']):
    p = pkgs[i]
    rows.append(f"{p['name']} {p['version']}: {p.get('license') or 'see files'}  {p.get('repository') or ''}".rstrip())
    src = os.path.dirname(p['manifest_path'])
    dst = os.path.join(out, 'rust', f"{p['name']}-{p['version']}")
    for f in os.listdir(src):
        if f.upper().startswith(('LICENSE', 'LICENCE', 'COPYING', 'NOTICE', 'COPYRIGHT')) and os.path.isfile(os.path.join(src, f)):
            os.makedirs(dst, exist_ok=True)
            shutil.copy(os.path.join(src, f), dst)
with open(os.path.join(out, 'rust-crates.txt'), 'w') as f:
    f.write('Rust libraries built into fasT (license texts in the rust folder):\n\n' + '\n'.join(rows) + '\n')

if len(sys.argv) > 3:
    pkgdir, dbdir, shipped = sys.argv[3:6]
    files = set()
    for base, _, names in os.walk(shipped):
        for n in names:
            files.add(os.path.relpath(os.path.join(base, n), shipped).replace(os.sep, '/').lower())
    descs = {}
    for d in os.listdir(dbdir):
        sec, cur = None, {}
        for line in open(os.path.join(dbdir, d, 'desc'), encoding='utf-8', errors='replace'):
            line = line.rstrip('\n')
            if line.startswith('%') and line.endswith('%'):
                sec = line.strip('%'); cur[sec] = []
            elif line and sec:
                cur[sec].append(line)
        descs[cur['FILENAME'][0]] = cur
    rows = []
    for fn in sorted(os.listdir(pkgdir)):
        if not fn.endswith('.pkg.tar.zst'):
            continue
        listing = subprocess.run(['tar', '--zstd', '-tf', os.path.join(pkgdir, fn)], capture_output=True, text=True, check=True).stdout
        # The DLLs ship next to the programs, not in bin/.
        owned = [l.removeprefix('ucrt64/').removeprefix('bin/').lower() for l in listing.splitlines()]
        if not any(o in files for o in owned):
            continue
        d = descs[fn]
        name = d['NAME'][0].removeprefix('mingw-w64-ucrt-x86_64-')
        base = d.get('BASE', [name])[0].removeprefix('mingw-w64-')
        rows.append(f"{name} {d['VERSION'][0]}: {' '.join(d.get('LICENSE', ['?']))}  {(d.get('URL') or [''])[0]}\n"
                    f"    build recipe and sources: https://github.com/msys2/MINGW-packages/tree/master/mingw-w64-{base}")
        src = os.path.join(os.path.dirname(pkgdir), 'sysroot', 'ucrt64', 'share', 'licenses', name)
        if os.path.isdir(src):
            shutil.copytree(src, os.path.join(out, 'windows-libraries', name), dirs_exist_ok=True)
    with open(os.path.join(out, 'windows-libraries.txt'), 'w', newline='\r\n') as f:
        f.write('Libraries shipped with fasT for Windows, built by the MSYS2 project (ucrt64):\n'
                '(license texts in the windows-libraries folder)\n\n' + '\n'.join(rows) + '\n')
