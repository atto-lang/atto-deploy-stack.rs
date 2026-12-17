"""Local transport experiment only. No Atto runtime or Kubernetes dependency."""
import asyncio
from contextlib import AsyncExitStack
import json
import multiprocessing
from pathlib import Path
import ssl
import subprocess
import tempfile
import unittest


def tls(root, server):
    cert = str(root / "cert.pem")
    if server:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(cert, str(root / "key.pem"))
    else:
        ctx = ssl.create_default_context(cafile=cert)
    return ctx


async def exchange(port, ctx, message):
    reader, writer = await asyncio.open_connection("127.0.0.1", port, ssl=ctx,
                                                    server_hostname="localhost", limit=1024)
    try:
        writer.write(json.dumps(message).encode() + b"\n")
        await writer.drain()
        return json.loads(await reader.readline())
    finally:
        writer.close()
        await writer.wait_closed()


async def listen(stack, ctx, handle):
    async def serve(reader, writer):
        try:
            request = json.loads(await asyncio.wait_for(reader.readline(), 5))
            result = await handle(request)
            writer.write(json.dumps(result).encode() + b"\n")
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()
    server = await asyncio.start_server(serve, "127.0.0.1", 0, ssl=ctx, limit=1024)
    await stack.enter_async_context(server)
    return server.sockets[0].getsockname()[1]


def owner(root, pipe):
    async def run():
        applied = {}

        async def commit(msg):
            if msg["key"] != "account-7" or msg["epoch"] != 12:
                return "fenced"
            if msg["id"] in applied:
                return "duplicate" if applied[msg["id"]] == msg["value"] else "conflict"
            applied[msg["id"]] = msg["value"]
            return len(applied)

        async with AsyncExitStack() as stack:
            pipe.send(await listen(stack, tls(root, True), commit))
            await asyncio.to_thread(pipe.recv)
    asyncio.run(run())


async def exercise(root, target):
    client = tls(root, False)
    server = tls(root, True)

    async def forward(msg):
        if msg["hops"] <= 0:
            return "exhausted"
        return await exchange(target, client, dict(msg, hops=msg["hops"]-1))

    async with AsyncExitStack() as stack:
        ports = [await listen(stack, server, forward) for _ in range(50)]
        msg = dict(key="account-7", epoch=12, id=0, value=1, hops=1)
        results = await asyncio.gather(*(exchange(p, client, dict(msg, id=i))
                                         for i, p in enumerate(ports)))
        checks = [await exchange(ports[1], client, dict(msg, **change)) for change in
                  [{}, dict(value=2), dict(epoch=11, id=50), dict(hops=0, id=50),
                   dict(key="account-8", id=50), dict(id=50)]]
        return sorted(results), checks


class Forward(unittest.TestCase):
    def test_fifty_edges(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                            "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
                            "-days", "1", "-keyout", str(root/"key.pem"), "-out", str(root/"cert.pem")],
                           check=True, stderr=subprocess.PIPE, timeout=20)
            ctx = multiprocessing.get_context("spawn")
            parent, child = ctx.Pipe()
            process = ctx.Process(target=owner, args=(root, child))
            process.start()
            child.close()
            try:
                self.assertTrue(parent.poll(10))
                results, checks = asyncio.run(asyncio.wait_for(exercise(root, parent.recv()), 30))
                self.assertEqual(results, list(range(1, 51)))
                self.assertEqual(checks, ["duplicate", "conflict", "fenced", "exhausted", "fenced", 51])
            finally:
                if process.is_alive():
                    parent.send("stop")
                parent.close()
                process.join(5)
                if process.is_alive():
                    process.kill()
                    process.join()
            self.assertEqual(process.exitcode, 0)
