import json
import uuid
import os
from fastapi import FastAPI, WebSocket, WebSocketDisconnect

app = FastAPI()
rooms: dict[str, list[WebSocket]] = {}
history: dict[str, list[dict]] = {}
HISTORY_FILE = "messages.json"

if os.path.exists(HISTORY_FILE):
    with open(HISTORY_FILE, "r", encoding="utf-8") as f:
        history = json.load(f)

def save_history():
    with open(HISTORY_FILE, "w", encoding="utf-8") as f:
        json.dump(history, f, ensure_ascii=False)

@app.websocket("/ws/{room_id}")
async def signaling(ws: WebSocket, room_id: str):
    await ws.accept()
    if room_id not in rooms:
        rooms[room_id] = []
    rooms[room_id].append(ws)
    peer_id = str(uuid.uuid4())[:8]
    await ws.send_json({"type": "joined", "peer_id": peer_id})

    if room_id in history:
        for msg in history[room_id][-50:]:
            await ws.send_json({"type": "history", "message": msg})

    try:
        while True:
            data = await ws.receive_text()
            msg = json.loads(data)

            if msg.get("type") == "message":
                msg["time"] = msg.get("time", "")
                history.setdefault(room_id, []).append(msg)
                if len(history[room_id]) > 200:
                    history[room_id] = history[room_id][-200:]
                save_history()

            for peer in rooms[room_id]:
                if peer is not ws:
                    await peer.send_text(data)
    except WebSocketDisconnect:
        rooms[room_id].remove(ws)
        if not rooms[room_id]:
            del rooms[room_id]
        else:
            for peer in rooms[room_id]:
                await peer.send_json({"type": "peer_left"})

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
