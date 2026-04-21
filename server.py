"""
Boss Radar - FastAPI WebSocket Server
A lightweight real-time relay server that manages group rooms and broadcasts
alert messages to all connected clients within the same room.

Usage:
    python server.py                     # Run on default port 8765
    python server.py --port 8080         # Custom port
    python server.py --host 0.0.0.0      # Listen on all interfaces
"""

import argparse
import asyncio
import json
import time
from datetime import datetime, timezone
from typing import Dict, Set

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
import uvicorn


app = FastAPI(
    title="Boss Radar Server",
    description="Real-time alert relay for office friend groups",
    version="1.0.0",
)

# ---------------------------------------------------------------------------
# Connection Manager
# ---------------------------------------------------------------------------

class ConnectionManager:
    """Manages WebSocket connections organized by room (group) ID."""

    def __init__(self):
        # room_id -> set of WebSocket connections
        self.rooms: Dict[str, Set[WebSocket]] = {}
        # Track connection metadata
        self.connection_info: Dict[WebSocket, dict] = {}
        self._lock = asyncio.Lock()

    async def connect(self, room_id: str, websocket: WebSocket, display_name: str = "Unknown"):
        """Accept a WebSocket and add it to a room."""
        await websocket.accept()
        async with self._lock:
            if room_id not in self.rooms:
                self.rooms[room_id] = set()
            self.rooms[room_id].add(websocket)
            self.connection_info[websocket] = {
                "room_id": room_id,
                "display_name": display_name,
                "connected_at": datetime.now(timezone.utc).isoformat(),
            }
        # Notify room about new member
        member_count = len(self.rooms.get(room_id, set()))
        await self.broadcast(room_id, {
            "type": "system",
            "message": f"{display_name} joined the group",
            "member_count": member_count,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }, exclude=websocket)
        # Send welcome message to the new connection
        await websocket.send_json({
            "type": "welcome",
            "message": f"Connected to Boss Radar. {member_count} member(s) online.",
            "member_count": member_count,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        })
        print(f"[Server] {display_name} connected to room {room_id[:8]}... "
              f"({member_count} members)")

    async def disconnect(self, websocket: WebSocket):
        """Remove a WebSocket from its room."""
        async with self._lock:
            info = self.connection_info.pop(websocket, {})
            room_id = info.get("room_id")
            display_name = info.get("display_name", "Unknown")
            if room_id and room_id in self.rooms:
                self.rooms[room_id].discard(websocket)
                if not self.rooms[room_id]:
                    del self.rooms[room_id]
                    print(f"[Server] Room {room_id[:8]}... is now empty, removed.")
                else:
                    member_count = len(self.rooms[room_id])
                    print(f"[Server] {display_name} disconnected from room {room_id[:8]}... "
                          f"({member_count} members remaining)")
                    # Notify remaining members
                    await self.broadcast(room_id, {
                        "type": "system",
                        "message": f"{display_name} left the group",
                        "member_count": member_count,
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                    })

    async def broadcast(self, room_id: str, message: dict, exclude: WebSocket = None):
        """Broadcast a message to all connections in a room except the excluded one."""
        if room_id not in self.rooms:
            return
        dead_connections = []
        for connection in self.rooms[room_id].copy():
            if connection == exclude:
                continue
            try:
                await connection.send_json(message)
            except Exception:
                dead_connections.append(connection)
        # Clean up dead connections
        for dead in dead_connections:
            self.rooms[room_id].discard(dead)
            self.connection_info.pop(dead, None)

    async def broadcast_all(self, room_id: str, message: dict):
        """Broadcast a message to ALL connections in a room (including sender)."""
        if room_id not in self.rooms:
            return
        dead_connections = []
        for connection in self.rooms[room_id].copy():
            try:
                await connection.send_json(message)
            except Exception:
                dead_connections.append(connection)
        for dead in dead_connections:
            self.rooms[room_id].discard(dead)
            self.connection_info.pop(dead, None)


manager = ConnectionManager()

# ---------------------------------------------------------------------------
# HTTP Endpoints
# ---------------------------------------------------------------------------

@app.get("/")
async def root():
    """Health check and server info."""
    total_connections = sum(len(conns) for conns in manager.rooms.values())
    return JSONResponse({
        "service": "Boss Radar Server",
        "status": "running",
        "version": "1.0.0",
        "rooms_active": len(manager.rooms),
        "total_connections": total_connections,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    })


@app.get("/health")
async def health():
    """Simple health check endpoint."""
    return {"status": "ok"}


# ---------------------------------------------------------------------------
# WebSocket Endpoint
# ---------------------------------------------------------------------------

@app.websocket("/ws/{room_id}")
async def websocket_endpoint(websocket: WebSocket, room_id: str):
    """
    WebSocket endpoint for a specific room.
    
    Expected client messages:
    - {"type": "join", "display_name": "Alice"}
    - {"type": "alert", "boss_name": "Genet", "sender_name": "Alice"}
    - {"type": "false_alarm", "sender_name": "Alice"}
    - {"type": "ping"}
    """
    display_name = "Unknown"

    try:
        # Wait for the join message first
        await websocket.accept()

        # Read the first message which should be a join
        try:
            first_msg = await asyncio.wait_for(websocket.receive_json(), timeout=10.0)
            if first_msg.get("type") == "join":
                display_name = first_msg.get("display_name", "Unknown")
        except asyncio.TimeoutError:
            await websocket.close(code=4001, reason="Join timeout")
            return
        except Exception:
            pass

        # Add to room (re-register since we already accepted)
        if room_id not in manager.rooms:
            manager.rooms[room_id] = set()
        manager.rooms[room_id].add(websocket)
        manager.connection_info[websocket] = {
            "room_id": room_id,
            "display_name": display_name,
            "connected_at": datetime.now(timezone.utc).isoformat(),
        }

        member_count = len(manager.rooms.get(room_id, set()))
        # Notify others
        await manager.broadcast(room_id, {
            "type": "system",
            "message": f"{display_name} joined the group",
            "member_count": member_count,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }, exclude=websocket)
        # Welcome
        await websocket.send_json({
            "type": "welcome",
            "message": f"Connected to Boss Radar. {member_count} member(s) online.",
            "member_count": member_count,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        })
        print(f"[Server] {display_name} connected to room {room_id[:8]}... ({member_count} members)")

        # --- Main message loop ---
        while True:
            data = await websocket.receive_json()
            msg_type = data.get("type", "")
            timestamp = datetime.now(timezone.utc).isoformat()

            if msg_type == "alert":
                # Broadcast boss alert to the entire room (including sender for confirmation)
                alert_msg = {
                    "type": "alert",
                    "boss_name": data.get("boss_name", "Unknown Boss"),
                    "sender_name": data.get("sender_name", display_name),
                    "timestamp": timestamp,
                    "message_id": f"{room_id[:8]}-{int(time.time()*1000)}",
                }
                print(f"[Server] !! ALERT in room {room_id[:8]}...: "
                      f"{alert_msg['boss_name']} spotted by {alert_msg['sender_name']}")
                await manager.broadcast_all(room_id, alert_msg)

            elif msg_type == "false_alarm":
                # Broadcast false alarm to clear alerts
                false_alarm_msg = {
                    "type": "false_alarm",
                    "sender_name": data.get("sender_name", display_name),
                    "timestamp": timestamp,
                }
                print(f"[Server] OK FALSE ALARM in room {room_id[:8]}... "
                      f"by {false_alarm_msg['sender_name']}")
                await manager.broadcast_all(room_id, false_alarm_msg)

            elif msg_type == "ping":
                # Respond with pong for keep-alive
                await websocket.send_json({
                    "type": "pong",
                    "timestamp": timestamp,
                })

            else:
                # Unknown message type
                await websocket.send_json({
                    "type": "error",
                    "message": f"Unknown message type: {msg_type}",
                    "timestamp": timestamp,
                })

    except WebSocketDisconnect:
        print(f"[Server] {display_name} disconnected (WebSocketDisconnect)")
    except Exception as e:
        print(f"[Server] Error with {display_name}: {e}")
    finally:
        await manager.disconnect(websocket)


# ---------------------------------------------------------------------------
# Entry Point
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Boss Radar WebSocket Server")
    parser.add_argument("--host", default="0.0.0.0", help="Host to bind to (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=8765, help="Port to listen on (default: 8765)")
    args = parser.parse_args()

    print(f"""
+----------------------------------------------+
|          BOSS RADAR SERVER                    |
|                                               |
|  Real-time alert relay for office groups      |
|  Host: {args.host:<40}|
|  Port: {args.port:<40}|
|                                               |
|  WebSocket: ws://{args.host}:{args.port}/ws/<room_id>   |
|  Health:    http://{args.host}:{args.port}/health        |
+----------------------------------------------+
""")

    uvicorn.run(
        app,
        host=args.host,
        port=args.port,
        log_level="info",
        ws_ping_interval=30,
        ws_ping_timeout=10,
    )


if __name__ == "__main__":
    main()
