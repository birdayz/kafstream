#!/usr/bin/env python3
"""Passes everything on to the S3 of the dev stack, but keeps each write for some milliseconds.

    slow-s3.py PORT MILLISECONDS
"""

import asyncio
import sys

port, delay = int(sys.argv[1]), int(sys.argv[2]) / 1000


async def copy(reader, writer, slow):
    try:
        while data := await reader.read(1 << 18):
            if slow and data.startswith((b"PUT ", b"POST ")):
                await asyncio.sleep(delay)
            writer.write(data)
            await writer.drain()
    except ConnectionError:
        pass
    finally:
        writer.close()


async def connected(reader, writer):
    s3_reader, s3_writer = await asyncio.open_connection("127.0.0.1", 19000)
    await asyncio.gather(copy(reader, s3_writer, True), copy(s3_reader, writer, False))


async def main():
    server = await asyncio.start_server(connected, "127.0.0.1", port)
    await server.serve_forever()


asyncio.run(main())
