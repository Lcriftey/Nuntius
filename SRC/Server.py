import asyncio
import json
import base64
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from typing import Dict, Optional

app = FastAPI()
app.mount("/static", StaticFiles(directory="static"), name="static")

# Diccionarios de conexiones
connections: Dict[str, WebSocket] = {}
ws_to_user: Dict[WebSocket, str] = {}
lock = asyncio.Lock()


@app.get("/")
async def root():
    return HTMLResponse(open("static/index.html", "r", encoding="utf-8").read())


async def send_json_safe(ws: WebSocket, obj):
    """Enviar JSON con manejo de errores"""
    try:
        await ws.send_text(json.dumps(obj))
    except:
        pass


async def broadcast(msg_obj, exclude: Optional[WebSocket] = None):
    """Enviar un mensaje a todos los clientes conectados (menos uno opcional)"""
    async with lock:
        conns = list(connections.values())
    for ws in conns:
        if ws is not exclude:
            await send_json_safe(ws, msg_obj)


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()

    # Primer mensaje debe ser la introducción (username)
    try:
        raw = await ws.receive_text()
        msg = json.loads(raw)
    except:
        await ws.close()
        return

    if msg.get("type") != "introduce" or not msg.get("username"):
        await ws.close()
        return

    username = msg["username"].strip()
    async with lock:
        if username in connections:
            await send_json_safe(ws, {"type": "introduce_nack", "reason": "username_taken"})
            await ws.close()
            return
        connections[username] = ws
        ws_to_user[ws] = username

    # Notificar a todos que un nuevo usuario entró
    await broadcast({"type": "system", "text": f"🔵 {username} se ha unido al chat"})

    try:
        while True:
            raw = await ws.receive_text()
            try:
                obj = json.loads(raw)
            except:
                continue

            user = ws_to_user.get(ws)
            if not user:
                continue

            # ✅ Mensajes de chat
            if obj.get("type") == "message":
                text = obj.get("text", "").strip()
                if not text:
                    continue

                # ✅ Comando de mensaje privado
                if text.lower().startswith("/private"):
                    parts = text.split(maxsplit=2)  # /private Usuario mensaje
                    if len(parts) < 3:
                        await send_json_safe(ws, {"type": "system", "text": "❌ Uso: /private <usuario> <mensaje>"})
                        continue

                    target_user, msg_text = parts[1], parts[2]
                    target_ws = connections.get(target_user)

                    if not target_ws:
                        await send_json_safe(ws, {"type": "system", "text": f"❌ Usuario {target_user} no encontrado."})
                        continue

                    # Enviar mensaje privado
                    await send_json_safe(target_ws, {"type": "private_message", "from": user, "text": msg_text})
                    # Mostrar al remitente su propio mensaje
                    await send_json_safe(ws, {"type": "private_message", "from": user, "text": msg_text})
                    continue

                # ✅ Mensaje público
                await broadcast({"type": "message", "from": user, "text": text})

            # ✅ Envío de archivo
            elif obj.get("type") == "file":
                filename = obj.get("filename")
                data = obj.get("data")  # base64
                await broadcast({"type": "file", "from": user, "filename": filename, "data": data}, exclude=None)

    except WebSocketDisconnect:
        pass
    finally:
        # ✅ Limpiar conexiones cuando alguien se desconecta
        user = ws_to_user.pop(ws, None)
        if user:
            connections.pop(user, None)
            await broadcast({"type": "system", "text": f"🔴 {user} se ha desconectado"})
