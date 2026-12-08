"""Print the DLLs (from BINDIR) that the given programs need, directly or not."""
import os, subprocess, sys
bindir = sys.argv[1]
have = {f.lower(): f for f in os.listdir(bindir) if f.lower().endswith('.dll')}
todo, seen = list(sys.argv[2:]), set()
while todo:
    out = subprocess.run(['x86_64-w64-mingw32-objdump', '-p', todo.pop()], capture_output=True, text=True, check=True).stdout
    for line in out.splitlines():
        if 'DLL Name:' in line:
            n = line.split('DLL Name:')[1].strip().lower()
            if n in have and n not in seen:
                seen.add(n)
                todo.append(os.path.join(bindir, have[n]))
for n in sorted(seen):
    print(have[n])
