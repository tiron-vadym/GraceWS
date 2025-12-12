# FastAPI WebSocket server with graceful shutdown


## Overview


This small project implements a WebSocket server using FastAPI that supports real-time notifications and a graceful shutdown mechanism.


## Features

* Real-time WebSocket communication
* Automatic broadcast messages every 10 seconds
* Graceful shutdown with configurable timeout (30 minutes)
* Connection management and monitoring
* Built-in HTML test client
* Status endpoint for health checks




## Files
- `main.py` — FastAPI app. Run with `uvicorn main:app`.




## Setup


1. Create a virtual environment (recommended) and install requirements:


```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```


## Testing the WebSocket Endpoint
* Open your browser and navigate to http://localhost:8000
* Click the "Connect" button to establish a WebSocket connection

You'll see:
* Welcome message upon connection
* Test notifications every 10 seconds
* Connection status updates


## Graceful Shutdown Logic
The graceful shutdown mechanism ensures that active WebSocket connections can complete their work before the server terminates, preventing data loss and providing a better user experience.
