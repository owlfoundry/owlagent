"""Single-request file worker for a Host-selected Linux Python 3 executable."""

import base64
import errno
import json
import os
import signal
import stat
import struct
import sys
from contextlib import closing, contextmanager

MAX_IO = 1024 * 1024
MAX_METADATA = 256 * 1024
MAX_REPLY = 2 * 1024 * 1024 - 4
MAX_ENTRIES = 10_000
MAX_DEPTH = 128
STDIN_TIMEOUT_SECONDS = 30
DIR = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
FILE = os.O_NOFOLLOW | os.O_NONBLOCK


class Refused(Exception):
    pass


@contextmanager
def fd(number):
    try:
        yield number
    finally:
        os.close(number)


def components(path):
    if path == "/":
        return ()
    items = tuple(path[1:].split("/"))
    if not path.startswith("/") or any(
        name in ("", ".", "..") or "\0" in name for name in items
    ):
        raise Refused("invalid_path")
    if len(items) > MAX_DEPTH:
        raise Refused("limit")
    return items


def display(path):
    return "/" + "/".join(path)


def beneath(path, root):
    return path[: len(root)] == root


@contextmanager
def directory(anchor, components):
    current = os.dup(anchor)
    try:
        for name in components:
            successor = os.open(name, DIR, dir_fd=current)
            os.close(current)
            current = successor
        yield current
    finally:
        os.close(current)


def require_regular_or_directory(info):
    if not (stat.S_ISREG(info.st_mode) or stat.S_ISDIR(info.st_mode)):
        raise Refused("invalid_path")
    return info


def inspect(parent, name):
    return require_regular_or_directory(os.stat(name, dir_fd=parent, follow_symlinks=False))


def regular(number):
    info = os.fstat(number)
    if not stat.S_ISREG(info.st_mode):
        raise Refused("invalid_path")
    return info


def read(parent, name, offset, limit):
    with fd(os.open(name, os.O_RDONLY | FILE, dir_fd=parent)) as number:
        if offset > regular(number).st_size:
            raise Refused("invalid_offset")
        os.lseek(number, offset, os.SEEK_SET)
        data = bytearray()
        while len(data) < limit:
            chunk = os.read(number, limit - len(data))
            if not chunk:
                break
            data.extend(chunk)
    return bytes(data)


def write(parent, name, data, overwrite, existing=False):
    try:
        if not stat.S_ISREG(inspect(parent, name).st_mode):
            raise Refused("invalid_path")
    except FileNotFoundError:
        if existing:
            raise
    changed = False
    try:
        if not existing:
            try:
                number = os.open(name, os.O_WRONLY | FILE | os.O_CREAT | os.O_EXCL, 0o666, dir_fd=parent)
                changed = True
            except FileExistsError:
                if not overwrite:
                    raise
        if not changed:
            number = os.open(name, os.O_WRONLY | FILE, dir_fd=parent)
        with fd(number):
            regular(number)
            if not changed:
                changed = True
                os.ftruncate(number, 0)
            remaining = memoryview(data)
            while remaining:
                count = os.write(number, remaining)
                if not count:
                    raise OSError(errno.EIO, "short write")
                remaining = remaining[count:]
    except (OSError, Refused) as error:
        if changed:
            raise Refused("partial_write") from error
        raise
    return {"kind": "changed", "bytes_written": len(data)}


def patch(parent, name, input_bytes, old_length):
    data = read(parent, name, 0, MAX_IO + 1)
    if len(data) > MAX_IO:
        raise Refused("limit")
    text = data.decode("utf-8")
    old = input_bytes[:old_length].decode("utf-8")
    new = input_bytes[old_length:].decode("utf-8")
    start = text.find(old)
    if start < 0 or text.find(old, start + 1) >= 0:
        raise Refused("conflict")
    changed = (text[:start] + new + text[start + len(old) :]).encode("utf-8")
    if len(changed) > MAX_IO:
        raise Refused("limit")
    return write(parent, name, changed, True, existing=True)


def entry(path, info):
    kind = "other"
    if stat.S_ISREG(info.st_mode):
        kind = "file"
    elif stat.S_ISDIR(info.st_mode):
        kind = "directory"
    return {"path": display(path), "kind": kind, "size": info.st_size}


class Walk:
    def __init__(self, excluded, recursive):
        self.excluded = excluded
        self.recursive = recursive
        self.count = 0

    def names(self, parent, path):
        names = []
        with os.scandir(parent) as entries:
            for child in entries:
                self.count += 1
                if self.count > MAX_ENTRIES:
                    raise Refused("limit")
                if path + (child.name,) not in self.excluded:
                    if len(path) >= MAX_DEPTH:
                        raise Refused("limit")
                    if child.name.encode("utf-8") != os.fsencode(child.name):
                        raise Refused("unrepresentable")
                    names.append(child.name)
        return sorted(names)

    def descend(self, parent, path):
        for name in self.names(parent, path):
            child = path + (name,)
            info = os.stat(name, dir_fd=parent, follow_symlinks=False)
            yield parent, name, child, info
            if self.recursive and stat.S_ISDIR(info.st_mode):
                with fd(os.open(name, DIR, dir_fd=parent)) as subdir:
                    yield from self.descend(subdir, child)


def observations(parent, name, path, info, excluded, args, input_bytes):
    search = args["op"] == "search"
    if stat.S_ISDIR(info.st_mode):
        with fd(os.open(name, DIR, dir_fd=parent)) as base:
            walk = Walk(excluded, search or args["recursive"])
            # Keep each parent descriptor alive while consuming its entries.
            with closing(walk.descend(base, path)) as entries:
                return page(entries, search, args, input_bytes)
    if not search:
        raise Refused("invalid_path")
    return page([(parent, name, path, info)], search, args, input_bytes)


def lines(text):
    rows = text.split("\n")
    for index, line in enumerate(rows, 1):
        if index < len(rows):
            yield index, line.removesuffix("\r")
        elif line:
            yield index, line


def page(entries, search, args, input_bytes):
    hits = []
    offset = args["offset"]
    limit = args["limit"]
    literal = input_bytes.decode("utf-8") if search else ""
    remaining = MAX_IO
    for parent, name, path, info in entries:
        if search:
            if not stat.S_ISREG(info.st_mode):
                continue
            raw = read(parent, name, 0, remaining + 1)
            if len(raw) > remaining:
                raise Refused("limit")
            remaining -= len(raw)
            try:
                text = raw.decode("utf-8")
            except UnicodeDecodeError:
                continue
            matches = ((line_no, line) for line_no, line in lines(text) if literal in line)
        else:
            matches = [(0, "")]
        for line_no, line in matches:
            if offset:
                offset -= 1
                continue
            if len(hits) == limit:
                return result_page(search, hits, True)
            if search:
                raw_line = line.encode("utf-8")
                clipped = raw_line[: args["line_bytes"]].decode("utf-8", errors="ignore")
                hits.append({"path": display(path), "line": line_no, "text": clipped, "truncated": clipped != line})
            else:
                hits.append(entry(path, info))
    return result_page(search, hits, False)


def result_page(search, hits, more):
    key = "matches" if search else "entries"
    return {"kind": key, key: hits, "has_more": more}


def require_tree(parent, name, path, info, recursive):
    if stat.S_ISDIR(info.st_mode):
        with fd(os.open(name, DIR, dir_fd=parent)) as base:
            with closing(Walk(set(), recursive).descend(base, path)) as entries:
                for _, _, _, child_info in entries:
                    require_regular_or_directory(child_info)
                    if not recursive:
                        raise Refused("unsupported")


def delete(parent, name, path, walk, recursive, removed):
    if stat.S_ISDIR(inspect(parent, name).st_mode):
        if recursive:
            with fd(os.open(name, DIR, dir_fd=parent)) as base:
                for child in walk.names(base, path):
                    delete(base, child, path + (child,), walk, recursive, removed)
        os.rmdir(name, dir_fd=parent)
    else:
        os.unlink(name, dir_fd=parent)
    removed.append(None)


def rename(parent, name, dest_parent, dest_name):
    # Linux's RENAME_NOREPLACE keeps the no-overwrite contract atomic, including for directories.
    import ctypes

    call = getattr(ctypes.CDLL(None, use_errno=True), "renameat2", None)
    if call is None:
        raise Refused("unsupported")
    call.argtypes = (ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint)
    call.restype = ctypes.c_int
    if call(parent, os.fsencode(name), dest_parent, os.fsencode(dest_name), 1) != 0:
        error = ctypes.get_errno()
        if error in (errno.ENOSYS, errno.EOPNOTSUPP, errno.EINVAL):
            raise Refused("unsupported")
        raise OSError(error, "renameat2")


def perform(request, input_bytes):
    args = request["args"]
    op = args["op"]
    root, path = components(request["root"]), components(request["path"])
    excluded = {components(item) for item in request["excluded"]}
    if not beneath(path, root):
        raise Refused("invalid_path")
    if any(beneath(path, hidden) for hidden in excluded):
        raise Refused("denied")
    if op in ("move", "remove"):
        if path == root:
            raise Refused("invalid_path")
        if any(beneath(hidden, path) for hidden in excluded):
            raise Refused("denied")
    rel = path[len(root) :]
    with fd(os.open("/", DIR)) as anchor:
        with directory(anchor, root) as base:
            with directory(base, rel[:-1]) as parent:
                name = rel[-1] if rel else "."
                if op == "write":
                    return write(parent, name, input_bytes, args["overwrite"])
                info = inspect(parent, name)
                if op == "probe":
                    with fd(os.open(name, DIR, dir_fd=parent)):
                        if os.getcwd() != display(path):
                            raise Refused("invalid_path")
                    shell = args.get("shell")
                    if shell is not None and not (
                        os.path.isfile(shell) and os.access(shell, os.X_OK, effective_ids=True)
                    ):
                        raise Refused("invalid_path")
                    return {"ready": True}
                if op == "stat":
                    return {"kind": "stat", "entry": entry(path, info)}
                if op == "read":
                    data = read(parent, name, args["offset"], args["limit"] + 1)
                    return {"kind": "bytes", "data": base64.b64encode(data[: args["limit"]]).decode("ascii"), "has_more": len(data) > args["limit"]}
                if op == "patch":
                    return patch(parent, name, input_bytes, args["old_length"])
                if op in ("list", "search"):
                    return observations(parent, name, path, info, excluded, args, input_bytes)
                recursive = args["recursive"]
                require_tree(parent, name, path, info, recursive)
                if op == "move":
                    dest = components(args["destination"])
                    if not beneath(dest, root) or beneath(dest, path) or dest == root:
                        raise Refused("invalid_path")
                    if any(beneath(dest, hidden) or beneath(hidden, dest) for hidden in excluded):
                        raise Refused("denied")
                    with directory(base, dest[len(root) : -1]) as dest_parent:
                        rename(parent, name, dest_parent, dest[-1])
                elif op == "remove":
                    removed = []
                    try:
                        delete(parent, name, path, Walk(set(), recursive), recursive, removed)
                    except (OSError, Refused, UnicodeError) as error:
                        if removed:
                            raise Refused("partial_removal") from error
                        raise
                else:
                    raise Refused("unsupported")
                return {"kind": "changed", "bytes_written": None}


def reply(response):
    payload = json.dumps(response, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(payload) > MAX_REPLY:
        payload = b'{"kind":"error","code":"limit"}'
    sys.stdout.buffer.write(struct.pack(">I", len(payload)) + payload)
    sys.stdout.buffer.flush()


def main():
    # A disconnected Start or a partial SendInput can leave the guest pipe open.
    signal.signal(signal.SIGALRM, signal.SIG_DFL)
    signal.alarm(STDIN_TIMEOUT_SECONDS)
    try:
        metadata_length, input_length = struct.unpack(">II", sys.stdin.buffer.read(8))
        if metadata_length > MAX_METADATA or input_length > MAX_IO:
            reply({"kind": "error", "code": "limit"})
            return
        metadata = sys.stdin.buffer.read(metadata_length)
        input_bytes = sys.stdin.buffer.read(input_length)
        if len(metadata) != metadata_length or len(input_bytes) != input_length:
            raise EOFError
    finally:
        signal.alarm(0)
    try:
        response = perform(json.loads(metadata), input_bytes)
    except Refused as error:
        response = {"kind": "error", "code": str(error)}
    except UnicodeError:
        response = {"kind": "error", "code": "unrepresentable"}
    except OSError as error:
        code = {
            errno.ELOOP: "invalid_path", errno.ENOTDIR: "invalid_path", errno.EISDIR: "invalid_path",
            errno.ENAMETOOLONG: "invalid_path", errno.ENOENT: "not_found", errno.EEXIST: "conflict",
            errno.ENOTEMPTY: "conflict", errno.EACCES: "denied", errno.EPERM: "denied",
        }.get(error.errno, "io")
        response = {"kind": "error", "code": code}
    reply(response)


main()
