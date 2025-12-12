import asyncio
import signal
import time
import logging
from contextlib import asynccontextmanager
import json
from datetime import datetime

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
import uvicorn

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class ConnectionManager:
    """Manager for handling WebSocket connections"""

    def __init__(self):
        self.active_connections: set[WebSocket] = set()
        self.shutdown_event = asyncio.Event()
        self.shutdown_start_time = None
        self.max_shutdown_wait = 30 * 60  # 30 min in seconds

    async def connect(self, websocket: WebSocket):
        """Add a new connection"""
        await websocket.accept()
        self.active_connections.add(websocket)
        logger.info(f"New WebSocket connection. Total active: {len(self.active_connections)}")

    def disconnect(self, websocket: WebSocket):
        """Remove a connection"""
        self.active_connections.discard(websocket)
        logger.info(f"WebSocket connection closed. Active remaining: {len(self.active_connections)}")

        if self.shutdown_start_time and len(self.active_connections) == 0:
            logger.info("All connections closed during graceful shutdown")
            self.shutdown_event.set()

    async def send_personal_message(self, message: str, websocket: WebSocket):
        """Send a message to a specific client"""
        try:
            await websocket.send_text(message)
        except Exception as e:
            logger.error(f"Error sending a personal message: {e}")
            self.disconnect(websocket)

    async def broadcast(self, message: dict):
        """Broadcast a message to all connected clients"""
        if not self.active_connections:
            return

        message_str = json.dumps(message, ensure_ascii=False)
        disconnected = set()

        for connection in self.active_connections.copy():
            try:
                await connection.send_text(message_str)
            except Exception as e:
                logger.error(f"Error sending broadcast message: {e}")
                disconnected.add(connection)

        for conn in disconnected:
            self.disconnect(conn)

    def get_connection_count(self) -> int:
        """Get the number of active connections"""
        return len(self.active_connections)

    async def start_graceful_shutdown(self):
        """Initiate a graceful shutdown process"""
        self.shutdown_start_time = time.time()
        logger.info(f"Graceful shutdown initiated. Active connections: {self.get_connection_count()}")

        if self.get_connection_count() == 0:
            logger.info("No active connections, shutting down immediately")
            self.shutdown_event.set()
            return

        await self.broadcast({
            "type": "shutdown_notice",
            "message": "The server is shutting down. Please save your work.",
            "timestamp": datetime.now().isoformat()
        })

        asyncio.create_task(self._shutdown_timer())

    async def _shutdown_timer(self):
        """Timer for forced shutdown after 30 minutes"""
        try:
            await asyncio.sleep(self.max_shutdown_wait)
            if not self.shutdown_event.is_set():
                logger.warning(
                    f"Forced shutdown in 30 minutes. Connections remaining: {self.get_connection_count()}")
                self.shutdown_event.set()
        except asyncio.CancelledError:
            pass


manager = ConnectionManager()

background_tasks_running = True


async def notification_sender():
    """Background task to send messages every 10 seconds"""
    counter = 0
    while background_tasks_running:
        try:
            await asyncio.sleep(10)
            if not background_tasks_running:
                break

            counter += 1
            message = {
                "type": "notification",
                "message": f"Test message #{counter}",
                "timestamp": datetime.now().isoformat(),
                "active_connections": manager.get_connection_count()
            }

            await manager.broadcast(message)
            logger.info(f"Test message sent #{counter} to {manager.get_connection_count()} clients")

        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error(f"Error in notification_sender: {e}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifecycle management"""
    logger.info("Starting WebSocket server")

    def signal_handler():
        logger.info("Shutdown signal received")
        asyncio.create_task(manager.start_graceful_shutdown())

    # Registering signal handlers
    if hasattr(signal, 'SIGTERM'):
        signal.signal(signal.SIGTERM, lambda s, f: signal_handler())
    signal.signal(signal.SIGINT, lambda s, f: signal_handler())

    # Starting background task for messages
    notification_task = asyncio.create_task(notification_sender())

    try:
        yield
    finally:
        # Shutdown
        global background_tasks_running
        background_tasks_running = False

        logger.info("Graceful shutdown started")

        # Stop background tasks
        notification_task.cancel()
        try:
            await notification_task
        except asyncio.CancelledError:
            pass

        # If shutdown has not started yet
        if not manager.shutdown_start_time:
            await manager.start_graceful_shutdown()

        # Waiting for all connections to close or timeout
        try:
            await asyncio.wait_for(manager.shutdown_event.wait(), timeout=manager.max_shutdown_wait)
        except asyncio.TimeoutError:
            logger.warning("Timeout waiting for connections to close")

        logger.info("Graceful shutdown completed")


app = FastAPI(
    title="WebSocket Server з Graceful Shutdown",
    description="WebSocket server with graceful shutdown support",
    version="1.0.0",
    lifespan=lifespan
)


@app.get("/")
async def get():
    """Main page with test client"""
    return HTMLResponse("""
<!DOCTYPE html>
<html>
<head>
    <title>WebSocket Test Client</title>
    <meta charset="UTF-8">
</head>
<body>
    <h1>WebSocket Test Client</h1>
    <div id="status">Disconnected</div>
    <button id="connect">Connect</button>
    <button id="disconnect">Disconnect</button>
    <div id="messages"></div>

    <script>
        let ws = null;
        const status = document.getElementById('status');
        const messages = document.getElementById('messages');
        const connectBtn = document.getElementById('connect');
        const disconnectBtn = document.getElementById('disconnect');

        function connect() {
            ws = new WebSocket('ws://localhost:8000/ws');

            ws.onopen = function(event) {
                status.textContent = 'Connected';
                status.style.color = 'green';
                connectBtn.disabled = true;
                disconnectBtn.disabled = false;
            };

            ws.onmessage = function(event) {
                const message = JSON.parse(event.data);
                const div = document.createElement('div');
                div.innerHTML = `<strong>${message.type}:</strong> ${message.message} <small>(${message.timestamp})</small>`;
                messages.appendChild(div);
                messages.scrollTop = messages.scrollHeight;
            };

            ws.onclose = function(event) {
                status.textContent = 'Disconnected';
                status.style.color = 'red';
                connectBtn.disabled = false;
                disconnectBtn.disabled = true;
            };

            ws.onerror = function(error) {
                console.error('WebSocket error:', error);
            };
        }

        function disconnect() {
            if (ws) {
                ws.close();
            }
        }

        connectBtn.addEventListener('click', connect);
        disconnectBtn.addEventListener('click', disconnect);
    </script>
</body>
</html>
    """)


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket endpoint"""
    await manager.connect(websocket)

    welcome_message = {
        "type": "welcome",
        "message": "Welcome! You are connected to the WebSocket server.",
        "timestamp": datetime.now().isoformat()
    }
    await manager.send_personal_message(json.dumps(welcome_message, ensure_ascii=False), websocket)

    try:
        while True:
            data = await websocket.receive_text()
            logger.info(f"Message received from client: {data}")

            response = {
                "type": "echo",
                "message": f"Server received: {data}",
                "timestamp": datetime.now().isoformat()
            }
            await manager.send_personal_message(json.dumps(response, ensure_ascii=False), websocket)

    except WebSocketDisconnect:
        manager.disconnect(websocket)


@app.get("/status")
async def get_status():
    """Server status"""
    return {
        "active_connections": manager.get_connection_count(),
        "shutdown_in_progress": manager.shutdown_start_time is not None,
        "uptime_seconds": time.time() - (
                    manager.shutdown_start_time or time.time()) if manager.shutdown_start_time else None
    }


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        log_level="info"
    )
