from typing import List, Dict
from fastapi import WebSocket, WebSocketDisconnect
import asyncio
import json

class ConnectionManager:
    def __init__(self):
        self.active_connections: Dict[str, List[WebSocket]] = {}

    async def connect(self, websocket: WebSocket, channel: str = "market_summary"):
        await websocket.accept()
        if channel not in self.active_connections:
            self.active_connections[channel] = []
        self.active_connections[channel].append(websocket)

    def disconnect(self, websocket: WebSocket, channel: str = "market_summary"):
        if channel in self.active_connections:
            self.active_connections[channel].remove(websocket)

    async def broadcast(self, message: dict, channel: str = "market_summary"):
        """Envía un mensaje JSON a todos los clientes del canal."""
        if channel not in self.active_connections:
            return
            
        data = json.dumps(message)
        # Copia de la lista para evitar errores de concurrencia al remover desconectados
        for connection in self.active_connections[channel][:]:
            try:
                await connection.send_text(data)
            except Exception:
                self.active_connections[channel].remove(connection)

# Singleton global manager
manager = ConnectionManager()
