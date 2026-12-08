"""Copy a Windows .exe, marking the copy as a window program (no console)."""
import struct, sys
src, dst = sys.argv[1], sys.argv[2]
d = bytearray(open(src, 'rb').read())
pe = struct.unpack_from('<I', d, 0x3C)[0]
assert d[pe:pe + 4] == b'PE\0\0', 'not a PE file'
off = pe + 24 + 68  # optional header: Subsystem
assert struct.unpack_from('<H', d, off)[0] in (2, 3), 'unexpected subsystem'
struct.pack_into('<H', d, off, 2)  # IMAGE_SUBSYSTEM_WINDOWS_GUI
open(dst, 'wb').write(d)
