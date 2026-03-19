# Lan Chat Share

LAN-first chat and file sharing for small private groups. One machine hosts the room, everyone else joins from a browser on the same local network.

## Run

```bash
npm install
npm run dev
```

Production build:

```bash
npm run build
npm start
```

Environment variables:

```bash
HOST=0.0.0.0
PORT=8080
```

## Features

- Temporary nickname join flow with a shared room code
- WebSocket room updates for presence, chat, and file transfer lifecycle
- HTTP-backed message send path with WebSocket room updates for better mobile reliability
- Streamed uploads to the host and ranged downloads for resume support
- Persisted room history and file metadata in `data/state.json`
- QR code and host endpoint display for quick LAN join
- Chat-only in-room view once connected
