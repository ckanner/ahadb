"""Independent Python peer. Every invocation starts with an empty process."""
import asyncio
import json
import os
from pathlib import Path
import sys

from ahadb_cloud import Client, prepare

directory, port, mode, group = sys.argv[1:]
base = int(group)
root = Path(directory)
principal = "1/2/3"
target = "4/5/6/7"
token = "synthetic"


def journal(n):
    return root / f"attempt-{n}"


def save(n, raw):
    fd = os.open(journal(n), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as file:
        file.write(raw)
        file.flush()
        os.fsync(file.fileno())
    directory_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)
    return True


def report(n, action, reply):
    return dict(id=n, action=action, code=reply.code, raw=reply.raw.hex(), cut=reply.cut,
                ordinal=reply.ordinal, result=reply.result.hex() if reply.result else None)


async def run():
    ca = None if mode == "untrusted" else (root / "cert.pem").read_text()
    client = Client("localhost", int(port), principal, target, ca=ca)

    async def issue(n, timeout_ms):
        raw = prepare(principal, target, f"1/{n}", task=1, expected=0, operation=str(n))

        async def persist(record):
            return await asyncio.to_thread(save, n, record)

        reply = await client.transaction(raw, token, persist, timeout_ms=timeout_ms)
        return report(n, "transaction", reply)

    async def control(n, action="lookup"):
        reply = await getattr(client, action)(journal(n).read_bytes(), token)
        return report(n, action, reply)

    if mode == "issue":
        rows = await asyncio.gather(*(issue(base + offset, 10000) for offset in range(1, 5)))
        # Negative control. A second exclusive insert must fail before any POST.
        try:
            await issue(base + 1, 10000)
        except FileExistsError:
            pass
        else:
            raise AssertionError("duplicate journal accepted")
    elif mode == "resolve":
        rows = await asyncio.gather(*(control(base + offset) for offset in range(1, 5)))
        if rows[-1]["code"] != "UNKNOWN":
            raise AssertionError("cancel requires an unresolved attempt")
        rows.append(await control(base + 4, "cancel"))
    elif mode == "timeout":
        rows = [await issue(base + 1, 1500), await control(base + 1)]
    elif mode == "untrusted":
        if (await control(base + 1))["code"] != "UNKNOWN":
            raise AssertionError("untrusted endpoint accepted")
        rows = []
    else:
        raise ValueError("unexpected phase")
    print(json.dumps(dict(pid=os.getpid(), rows=rows)))


asyncio.run(run())
