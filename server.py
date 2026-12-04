#!/usr/bin/env python3
"""Local WebSocket multiplayer server for VICE CITY: BLAZING STREETS."""
import asyncio
import json
import secrets
import socket
import os
from collections import defaultdict
from pathlib import Path

import websockets
from websockets.exceptions import ConnectionClosed

HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", "8765"))
CLIENTS = {}  # websocket -> client state
ROOMS = defaultdict(set)


def local_ip():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(("8.8.8.8", 80))
        return sock.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        sock.close()


def safe_presence(data):
    if not isinstance(data, dict):
        return {}
    # Keep messages small and prevent arbitrary nested payloads.
    clean = {}
    for key, value in data.items():
        if isinstance(key, str) and len(key) <= 12 and isinstance(value, (str, int, float, bool, list, dict, type(None))):
            clean[key] = value
    return clean


def peer_view(ws):
    c = CLIENTS[ws]
    return {
        "peer": c["peer"],
        "room": c["room"],
        "presence": c["presence"],
        "kind": "viewer",
    }


async def send_json(ws, payload):
    await ws.send(json.dumps(payload, separators=(",", ":")))


async def broadcast_state(room_name=None):
    targets = []
    if room_name is None:
        targets = list(CLIENTS)
    else:
        targets = list(ROOMS.get(room_name, ()))
    for ws in targets:
        if ws not in CLIENTS:
            continue
        c = CLIENTS[ws]
        if room_name is None:
            peers = [peer_view(other) for other in CLIENTS]
        else:
            peers = [peer_view(other) for other in ROOMS.get(room_name, ()) if other in CLIENTS]
        try:
            await send_json(ws, {"type": "state", "peers": peers})
        except ConnectionClosed:
            pass


async def handler(ws):
    peer_id = secrets.token_urlsafe(8)
    CLIENTS[ws] = {
        "peer": peer_id,
        "room": None,
        "presence": {"nm": "Player", "ps": "online", "jt": 0},
    }
    await send_json(ws, {"type": "hello", "peer": peer_id})
    await broadcast_state()
    try:
        async for raw in ws:
            if len(raw) > 16_384:
                await send_json(ws, {"type": "error", "message": "Message too large"})
                continue
            try:
                msg = json.loads(raw)
            except (json.JSONDecodeError, TypeError):
                continue
            kind = msg.get("type")
            client = CLIENTS.get(ws)
            if not client:
                break

            if kind == "join":
                room = str(msg.get("room", ""))[:40]
                if not room.startswith("vc-") or len(room) < 5:
                    await send_json(ws, {"type": "error", "message": "Invalid room code"})
                    continue
                old = client["room"]
                if old:
                    ROOMS[old].discard(ws)
                    await broadcast_state(old)
                client["room"] = room
                ROOMS[room].add(ws)
                await send_json(ws, {"type": "room_joined", "room": room})
                await broadcast_state(room)
                await broadcast_state()
            elif kind == "leave":
                room = client["room"]
                if room:
                    ROOMS[room].discard(ws)
                    client["room"] = None
                    await broadcast_state(room)
                    await broadcast_state()
            elif kind == "global_presence":
                client["presence"].update(safe_presence(msg.get("presence")))
                await broadcast_state()
            elif kind == "presence":
                client["presence"].update(safe_presence(msg.get("presence")))
                room = client["room"]
                if room:
                    await broadcast_state(room)
                    await broadcast_state()
    except ConnectionClosed:
        pass
    finally:
        client = CLIENTS.pop(ws, None)
        if client:
            room = client["room"]
            if room:
                ROOMS[room].discard(ws)
                if not ROOMS[room]:
                    ROOMS.pop(room, None)
                else:
                    await broadcast_state(room)
            await broadcast_state()


async def main():
    ip = local_ip()
    print("=" * 62)
    print(" VICE CITY: BLAZING STREETS — LOCAL MULTIPLAYER SERVER")
    print("=" * 62)
    print(f"WebSocket endpoint: ws://0.0.0.0:{PORT}/ws")
    print(f"Local test page (when served separately): http://127.0.0.1:{PORT}/")
    print("Keep this window open while playing.")
    print("Press Ctrl+C to stop the server.")
    print("=" * 62)
    async with websockets.serve(handler, HOST, PORT, ping_interval=20, ping_timeout=20, max_size=16_384):
        await asyncio.Future()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\\nServer stopped.")
