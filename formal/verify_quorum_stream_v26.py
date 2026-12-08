"""Independent synthetic asyncio framing reference; not Rust or guest execution."""
import asyncio
import socket
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.exceptions import InvalidSignature

LENGTHS = {110, 125, 150, 157, 173}
KEY = Ed25519PrivateKey.from_private_bytes(bytes([42])*32)
BODY = b'ATQ1\x01' + bytes([9])*16 + bytes([7])*32 + (65537).to_bytes(8, 'big')
FRAME = BODY + KEY.sign(BODY)
PACKET = len(FRAME).to_bytes(2, 'big') + FRAME

def authenticate(body):
    if len(body) != 125 or body[:5] != b'ATQ1\x01':
        raise ValueError('synthetic prepare only')
    KEY.public_key().verify(body[-64:], body[:-64])
    return body

async def receive(reader, writer, deadline):
    try:
        async with asyncio.timeout(deadline):
            n = int.from_bytes(await reader.readexactly(2), 'big')
            if n not in LENGTHS:
                raise ValueError('length')
            return authenticate(await reader.readexactly(n))
    except BaseException:
        writer.close()
        raise

async def pair():
    a, b = socket.socketpair()
    a.setblocking(False)
    b.setblocking(False)
    reader, writer = await asyncio.open_connection(sock=a)
    return reader, writer, b

async def close(writer, peer):
    writer.close()
    peer.close()
    await writer.wait_closed()

async def expect_error(payload, kind, eof=False, deadline=0.2):
    reader, writer, peer = await pair()
    try:
        if payload:
            await asyncio.get_running_loop().sock_sendall(peer, payload)
        if eof:
            peer.shutdown(socket.SHUT_WR)
        try:
            await receive(reader, writer, deadline)
            raise AssertionError('unexpected admission')
        except kind:
            assert writer.is_closing()
    finally:
        await close(writer, peer)

async def main():
    # Exhaustive 16-bit length-prefix policy against independent oracle.
    for n in range(65536):
        assert (n in LENGTHS) == (n == 110 or n == 125 or n == 150 or n == 157 or n == 173)
    loop = asyncio.get_running_loop()
    # Every single split position, including the two-byte prefix.
    for split in range(len(PACKET)+1):
        reader, writer, peer = await pair()
        try:
            async def send():
                await loop.sock_sendall(peer, PACKET[:split])
                await asyncio.sleep(0)
                await loop.sock_sendall(peer, PACKET[split:])
            task = asyncio.create_task(send())
            assert await receive(reader, writer, 1) == FRAME
            await task
        finally:
            await close(writer, peer)
    for n in range(len(PACKET)):
        await expect_error(PACKET[:n], asyncio.IncompleteReadError, eof=True)
    for n in (0, 1, 109, 111, 124, 126, 149, 151, 156, 158, 172, 174, 65535):
        await expect_error(n.to_bytes(2, 'big'), ValueError)
    for i in range(len(FRAME)):
        corrupt = bytearray(PACKET)
        corrupt[2+i] ^= 1
        await expect_error(corrupt, (ValueError, InvalidSignature))
    reader, writer, peer = await pair()
    try:
        await loop.sock_sendall(peer, PACKET*3)
        for _ in range(3):
            assert await receive(reader, writer, 1) == FRAME
    finally:
        await close(writer, peer)
    await expect_error(PACKET[:1], TimeoutError, deadline=0.02)
    await expect_error(PACKET[:3], TimeoutError, deadline=0.02)
    reader, writer, peer = await pair()
    try:
        await loop.sock_sendall(peer, PACKET[:3])
        task = asyncio.create_task(receive(reader, writer, 1))
        await asyncio.sleep(0.01)
        task.cancel()
        try:
            await task
            raise AssertionError('cancellation ignored')
        except asyncio.CancelledError:
            assert writer.is_closing()
    finally:
        await close(writer, peer)
    print(dict(length_prefixes=65536, split_positions=len(PACKET)+1, truncations=len(PACKET), invalid_lengths=13, tampered_bytes=len(FRAME), concatenated_frames=3, deadlines=2, cancellations=1))

if __name__ == '__main__':
    asyncio.run(main())
