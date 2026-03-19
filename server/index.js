import { createReadStream, createWriteStream, existsSync } from "node:fs";
import { mkdir, readFile, rename, rm, stat, writeFile } from "node:fs/promises";
import http from "node:http";
import { networkInterfaces } from "node:os";
import path from "node:path";
import { randomBytes, randomUUID } from "node:crypto";
import { fileURLToPath } from "node:url";
import { WebSocketServer } from "ws";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const projectRoot = path.resolve(__dirname, "..");
const dataDir = path.join(projectRoot, "data");
const uploadDir = path.join(dataDir, "uploads");
const statePath = path.join(dataDir, "state.json");
const distDir = path.join(projectRoot, "dist");
const host = process.env.HOST || "0.0.0.0";
const port = Number(process.env.PORT || 8080);

const MAX_MESSAGE_LENGTH = 4000;
const MAX_FILE_SIZE = 200 * 1024 * 1024;
const MAX_CONCURRENT_UPLOADS = 3;
const ROOM_STORAGE_LIMIT = 2 * 1024 * 1024 * 1024;
const DEFAULT_ROOM_CODE = "localchat";
const MAX_JSON_BODY_SIZE = 64 * 1024;
const MAX_MESSAGES_PER_ROOM = 1000;
const MAX_FILES_PER_ROOM = 200;
const SESSION_RETENTION_MS = 12 * 60 * 60 * 1000;

const state = {
  rooms: new Map(),
  sessions: new Map(),
  inflightUploads: 0,
};

let saveTimer = null;
let savePromise = Promise.resolve();
let shutdownPromise = null;

await mkdir(uploadDir, { recursive: true });
await loadState();

const server = http.createServer(async (req, res) => {
  try {
    await routeRequest(req, res);
  } catch (error) {
    console.error(error);
    if (error.message === "request_body_too_large") {
      sendJson(res, 413, { error: "request_body_too_large" });
      return;
    }
    if (error instanceof SyntaxError) {
      sendJson(res, 400, { error: "invalid_json" });
      return;
    }
    sendJson(res, 500, { error: "internal_error" });
  }
});

server.keepAliveTimeout = 60_000;
server.headersTimeout = 65_000;
server.requestTimeout = 5 * 60_000;

const wss = new WebSocketServer({ noServer: true });

server.on("upgrade", (req, socket, head) => {
  const url = new URL(req.url || "/", `http://${req.headers.host}`);
  if (url.pathname !== "/ws") {
    socket.destroy();
    return;
  }

  const token = url.searchParams.get("token");
  const session = token ? state.sessions.get(token) : null;
  if (!session) {
    socket.destroy();
    return;
  }

  wss.handleUpgrade(req, socket, head, (ws) => {
    wss.emit("connection", ws, req, session);
  });
});

wss.on("connection", (ws, _req, session) => {
  session.ws = ws;
  if (!session.online) {
    session.online = true;
    session.lastSeenAt = new Date().toISOString();
    broadcastPresence(session.roomId, "presence.joined", session);
  }

  ws.send(
    JSON.stringify({
      type: "room.snapshot",
      payload: createRoomSnapshot(session.roomId),
    }),
  );

  ws.on("message", (raw) => {
    handleSocketMessage(session, raw);
  });

  ws.on("close", () => {
    session.ws = null;
    session.online = false;
    session.lastSeenAt = new Date().toISOString();
    broadcastPresence(session.roomId, "presence.left", session);
  });
});

setInterval(() => {
  for (const session of state.sessions.values()) {
    if (!session.ws || session.ws.readyState !== session.ws.OPEN) {
      continue;
    }
    session.ws.ping();
  }
}, 15000).unref();

setInterval(pruneInactiveSessions, 10 * 60 * 1000).unref();

server.on("clientError", (_error, socket) => {
  socket.end("HTTP/1.1 400 Bad Request\r\n\r\n");
});

server.listen(port, host, () => {
  console.log(`Lan Chat Share server listening on http://${host}:${port}`);
});

for (const signal of ["SIGINT", "SIGTERM"]) {
  process.on(signal, async () => {
    await shutdown(signal);
  });
}

async function routeRequest(req, res) {
  if (!req.url || !req.method) {
    sendJson(res, 400, { error: "invalid_request" });
    return;
  }

  const url = new URL(req.url, `http://${req.headers.host}`);

  if (req.method === "GET" && url.pathname === "/healthz") {
    sendJson(res, 200, { ok: true });
    return;
  }

  if (req.method === "GET" && url.pathname === "/api/config") {
    sendJson(res, 200, {
      appName: "Lan Chat Share",
      defaultRoomCode: DEFAULT_ROOM_CODE,
      hostAddresses: getHostAddresses(port),
      limits: {
        maxMessageLength: MAX_MESSAGE_LENGTH,
        maxFileSize: MAX_FILE_SIZE,
        maxConcurrentUploads: MAX_CONCURRENT_UPLOADS,
        roomStorageLimit: ROOM_STORAGE_LIMIT,
      },
    });
    return;
  }

  if (req.method === "POST" && url.pathname === "/api/rooms/join") {
    const body = await readJsonBody(req);
    const roomCode = normalizeRoomCode(body.roomCode || DEFAULT_ROOM_CODE);
    const nickname = normalizeNickname(body.nickname);

    if (!nickname) {
      sendJson(res, 400, { error: "nickname_required" });
      return;
    }

    const room = ensureRoom(roomCode);
    const session = createSession(room.id, nickname);
    sendJson(res, 200, {
      session: createSessionResponse(session),
      room: createRoomSnapshot(room.id),
    });
    return;
  }

  const messageMatch = url.pathname.match(/^\/api\/rooms\/([^/]+)\/messages$/);
  if (req.method === "POST" && messageMatch) {
    const roomId = decodeURIComponent(messageMatch[1]);
    const session = getAuthorizedSession(req, roomId, url);
    if (!session) {
      sendJson(res, 401, { error: "unauthorized" });
      return;
    }

    const body = await readJsonBody(req);
    const text = String(body.text || "").trim();
    if (!text || text.length > MAX_MESSAGE_LENGTH) {
      sendJson(res, 400, { error: "invalid_message" });
      return;
    }

    const message = createMessage(session, text);
    sendJson(res, 201, { message });
    return;
  }

  const snapshotMatch = url.pathname.match(/^\/api\/rooms\/([^/]+)\/snapshot$/);
  if (req.method === "GET" && snapshotMatch) {
    const roomId = decodeURIComponent(snapshotMatch[1]);
    const session = getAuthorizedSession(req, roomId, url);
    if (!session) {
      sendJson(res, 401, { error: "unauthorized" });
      return;
    }
    sendJson(res, 200, createRoomSnapshot(roomId));
    return;
  }

  const fileUploadMatch = url.pathname.match(/^\/api\/rooms\/([^/]+)\/files$/);
  if (req.method === "POST" && fileUploadMatch) {
    const roomId = decodeURIComponent(fileUploadMatch[1]);
    const session = getAuthorizedSession(req, roomId, url);
    if (!session) {
      sendJson(res, 401, { error: "unauthorized" });
      return;
    }
    await handleFileUpload(req, res, roomId, session);
    return;
  }

  const fileDownloadMatch = url.pathname.match(/^\/api\/rooms\/([^/]+)\/files\/([^/]+)$/);
  if (req.method === "GET" && fileDownloadMatch) {
    const roomId = decodeURIComponent(fileDownloadMatch[1]);
    const fileId = decodeURIComponent(fileDownloadMatch[2]);
    const session = getAuthorizedSession(req, roomId, url);
    if (!session) {
      sendJson(res, 401, { error: "unauthorized" });
      return;
    }
    await handleFileDownload(req, res, roomId, fileId);
    return;
  }

  if (req.method === "GET") {
    await serveStatic(url.pathname, res);
    return;
  }

  sendJson(res, 404, { error: "not_found" });
}

function handleSocketMessage(session, raw) {
  try {
    const event = JSON.parse(String(raw));

    if (event.type === "message.create") {
      const text = String(event.payload?.text || "").trim();
      if (!text || text.length > MAX_MESSAGE_LENGTH) {
        return;
      }

      const message = createMessage(session, text);

      if (event.payload?.clientMessageId && session.ws) {
        session.ws.send(
          JSON.stringify({
            type: "message.ack",
            payload: {
              clientMessageId: event.payload.clientMessageId,
              messageId: message.id,
            },
          }),
        );
      }
      return;
    }

    if (event.type === "typing.update") {
      broadcastRoomEvent(
        session.roomId,
        "typing.updated",
        {
          nickname: session.nickname,
          color: session.color,
          typing: Boolean(event.payload?.typing),
        },
        session.token,
      );
    }
  } catch (error) {
    console.error("socket message error", error);
  }
}

async function handleFileUpload(req, res, roomId, session) {
  if (state.inflightUploads >= MAX_CONCURRENT_UPLOADS) {
    sendJson(res, 429, { error: "upload_capacity_reached" });
    return;
  }

  const room = state.rooms.get(roomId);
  const fileName = sanitizeFileName(
    decodeURIComponent(req.headers["x-file-name"] || ""),
  );
  const declaredSize = Number(req.headers["x-file-size"] || 0);
  const fileType = String(req.headers["x-file-type"] || "application/octet-stream");

  if (!fileName || !declaredSize || Number.isNaN(declaredSize)) {
    sendJson(res, 400, { error: "invalid_upload_headers" });
    return;
  }

  if (declaredSize > MAX_FILE_SIZE) {
    sendJson(res, 413, { error: "file_too_large" });
    return;
  }

  const usedStorage = room.files
    .filter((file) => file.status === "completed")
    .reduce((total, file) => total + file.size, 0);
  if (usedStorage + declaredSize > ROOM_STORAGE_LIMIT) {
    sendJson(res, 413, { error: "room_storage_limit_exceeded" });
    return;
  }

  const fileId = randomUUID();
  const extension = path.extname(fileName).slice(0, 12);
  const diskName = `${fileId}${extension}`;
  const diskPath = path.join(uploadDir, diskName);
  const fileRecord = {
    id: fileId,
    roomId,
    name: fileName,
    size: declaredSize,
    mimeType: fileType,
    status: "uploading",
    bytesReceived: 0,
    createdAt: new Date().toISOString(),
    uploader: {
      nickname: session.nickname,
      color: session.color,
    },
    diskName,
  };

  room.files.push(fileRecord);
  trimRoomState(room);
  state.inflightUploads += 1;
  scheduleSave();
  broadcastRoomEvent(roomId, "file.upload_started", fileRecord);

  const stream = createWriteStream(diskPath, { flags: "wx" });
  let lastProgressAt = 0;
  let failed = false;

  req.on("data", (chunk) => {
    fileRecord.bytesReceived += chunk.length;
    if (fileRecord.bytesReceived > declaredSize || fileRecord.bytesReceived > MAX_FILE_SIZE) {
      failed = true;
      req.destroy(new Error("upload_limit_exceeded"));
      return;
    }

    const now = Date.now();
    if (now - lastProgressAt > 150) {
      lastProgressAt = now;
      broadcastRoomEvent(roomId, "file.upload_progress", {
        id: fileId,
        bytesReceived: fileRecord.bytesReceived,
        size: fileRecord.size,
      });
    }
  });

  req.pipe(stream);

  try {
    await new Promise((resolve, reject) => {
      req.on("aborted", () => reject(new Error("upload_aborted")));
      req.on("error", reject);
      stream.on("error", reject);
      stream.on("finish", resolve);
    });

    if (failed || fileRecord.bytesReceived !== declaredSize) {
      throw new Error("upload_incomplete");
    }

    fileRecord.status = "completed";
    fileRecord.completedAt = new Date().toISOString();
    scheduleSave();
    broadcastRoomEvent(roomId, "file.upload_completed", fileRecord);
    sendJson(res, 201, { file: fileRecord });
  } catch (error) {
    room.files = room.files.filter((file) => file.id !== fileId);
    await rm(diskPath, { force: true });
    broadcastRoomEvent(roomId, "file.upload_failed", {
      id: fileId,
      error: error.message,
    });
    sendJson(res, 500, { error: "upload_failed" });
  } finally {
    state.inflightUploads -= 1;
    scheduleSave();
  }
}

async function handleFileDownload(req, res, roomId, fileId) {
  const room = state.rooms.get(roomId);
  const file = room?.files.find((entry) => entry.id === fileId && entry.status === "completed");
  if (!file) {
    sendJson(res, 404, { error: "file_not_found" });
    return;
  }

  const diskPath = path.join(uploadDir, file.diskName);
  const info = await stat(diskPath);
  const range = req.headers.range;

  res.setHeader("Content-Type", file.mimeType || "application/octet-stream");
  res.setHeader(
    "Content-Disposition",
    `attachment; filename*=UTF-8''${encodeURIComponent(file.name)}`,
  );
  res.setHeader("Accept-Ranges", "bytes");

  if (!range) {
    res.writeHead(200, { "Content-Length": info.size });
    createReadStream(diskPath).pipe(res);
    return;
  }

  const [startPart, endPart] = range.replace("bytes=", "").split("-");
  const start = Number(startPart);
  const end = endPart ? Number(endPart) : info.size - 1;

  if (Number.isNaN(start) || Number.isNaN(end) || start > end || end >= info.size) {
    res.writeHead(416, { "Content-Range": `bytes */${info.size}` });
    res.end();
    return;
  }

  res.writeHead(206, {
    "Content-Length": end - start + 1,
    "Content-Range": `bytes ${start}-${end}/${info.size}`,
  });
  createReadStream(diskPath, { start, end }).pipe(res);
}

async function serveStatic(pathname, res) {
  if (!existsSync(distDir)) {
    sendHtml(
      res,
      200,
      "<!doctype html><html><body style='font-family:sans-serif;padding:24px'>Run <code>npm run dev</code> for development or <code>npm run build</code> before <code>npm start</code>.</body></html>",
    );
    return;
  }

  const requestedPath = pathname === "/" ? "/index.html" : pathname;
  const safePath = path.normalize(requestedPath).replace(/^(\.\.[/\\])+/, "");
  const filePath = path.join(distDir, safePath);
  const resolved = filePath.startsWith(distDir) ? filePath : path.join(distDir, "index.html");

  if (existsSync(resolved) && (await stat(resolved)).isFile()) {
    res.writeHead(200, {
      "Content-Type": guessContentType(resolved),
      "Cache-Control": resolved.includes(`${path.sep}assets${path.sep}`)
        ? "public, max-age=31536000, immutable"
        : "no-cache",
      ...securityHeaders(),
    });
    createReadStream(resolved).pipe(res);
    return;
  }

  const indexPath = path.join(distDir, "index.html");
  res.writeHead(200, {
    "Content-Type": "text/html; charset=utf-8",
    "Cache-Control": "no-cache",
    ...securityHeaders(),
  });
  createReadStream(indexPath).pipe(res);
}

function getAuthorizedSession(req, roomId, url = null) {
  const authHeader = req.headers.authorization;
  const headerToken = typeof authHeader === "string" && authHeader.startsWith("Bearer ")
    ? authHeader.slice(7)
    : req.headers["x-session-token"];
  const queryToken = url?.searchParams.get("token");
  const token = typeof headerToken === "string" && headerToken
    ? headerToken
    : queryToken;
  const session = typeof token === "string" ? state.sessions.get(token) : null;

  if (!session || session.roomId !== roomId) {
    return null;
  }

  return session;
}

function createSession(roomId, requestedNickname) {
  const nickname = dedupeNickname(roomId, requestedNickname);
  const session = {
    token: randomBytes(24).toString("hex"),
    roomId,
    nickname,
    color: pickColor(nickname),
    joinedAt: new Date().toISOString(),
    lastSeenAt: new Date().toISOString(),
    online: false,
    ws: null,
  };

  state.sessions.set(session.token, session);
  return session;
}

function createSessionResponse(session) {
  return {
    token: session.token,
    roomId: session.roomId,
    nickname: session.nickname,
    color: session.color,
  };
}

function createRoomSnapshot(roomId) {
  const room = state.rooms.get(roomId);
  return {
    room: {
      id: room.id,
      code: room.code,
      createdAt: room.createdAt,
    },
    users: [...state.sessions.values()]
      .filter((session) => session.roomId === roomId && session.online)
      .map((session) => ({
        token: session.token,
        nickname: session.nickname,
        color: session.color,
        joinedAt: session.joinedAt,
      })),
    messages: room.messages.slice(-250),
    files: room.files.slice(-100),
    limits: {
      maxMessageLength: MAX_MESSAGE_LENGTH,
      maxFileSize: MAX_FILE_SIZE,
      maxConcurrentUploads: MAX_CONCURRENT_UPLOADS,
      roomStorageLimit: ROOM_STORAGE_LIMIT,
    },
  };
}

function createMessage(session, text) {
  const room = state.rooms.get(session.roomId);
  const message = {
    id: randomUUID(),
    roomId: session.roomId,
    text,
    createdAt: new Date().toISOString(),
    sender: {
      nickname: session.nickname,
      color: session.color,
    },
  };

  room.messages.push(message);
  trimRoomState(room);
  scheduleSave();
  broadcastRoomEvent(session.roomId, "message.created", message);
  return message;
}

function broadcastPresence(roomId, type, session) {
  broadcastRoomEvent(roomId, type, {
    token: session.token,
    nickname: session.nickname,
    color: session.color,
    joinedAt: session.joinedAt,
  });
}

function broadcastRoomEvent(roomId, type, payload, exceptToken = null) {
  const message = JSON.stringify({ type, payload });
  for (const session of state.sessions.values()) {
    if (session.roomId !== roomId || !session.online || !session.ws) {
      continue;
    }
    if (exceptToken && session.token === exceptToken) {
      continue;
    }
    if (session.ws.readyState === session.ws.OPEN) {
      session.ws.send(message);
    }
  }
}

function ensureRoom(roomCode) {
  const roomId = roomCode.toLowerCase();
  if (state.rooms.has(roomId)) {
    return state.rooms.get(roomId);
  }

  const room = {
    id: roomId,
    code: roomCode,
    createdAt: new Date().toISOString(),
    messages: [],
    files: [],
  };
  state.rooms.set(roomId, room);
  scheduleSave();
  return room;
}

async function loadState() {
  ensureRoom(DEFAULT_ROOM_CODE);

  if (!existsSync(statePath)) {
    return;
  }

  try {
    const raw = await readFile(statePath, "utf8");
    const parsed = JSON.parse(raw);

    state.rooms.clear();
    for (const room of parsed.rooms || []) {
      state.rooms.set(room.id, {
        ...room,
        messages: Array.isArray(room.messages) ? room.messages : [],
        files: Array.isArray(room.files) ? room.files : [],
      });
    }
    ensureRoom(DEFAULT_ROOM_CODE);
  } catch (error) {
    console.error("Failed to load saved state", error);
  }
}

function scheduleSave() {
  if (saveTimer) {
    clearTimeout(saveTimer);
  }

  saveTimer = setTimeout(() => {
    persistState().catch((error) => {
      console.error("Failed to persist state", error);
    });
  }, 120);
}

async function persistState() {
  savePromise = savePromise.then(async () => {
    if (saveTimer) {
      clearTimeout(saveTimer);
      saveTimer = null;
    }

    const payload = JSON.stringify(
      {
        rooms: [...state.rooms.values()],
      },
      null,
      2,
    );

    const tempPath = `${statePath}.tmp`;
    await writeFile(tempPath, payload, "utf8");
    await rename(tempPath, statePath);
  });

  return savePromise;
}

async function readJsonBody(req) {
  const chunks = [];
  let total = 0;
  for await (const chunk of req) {
    total += chunk.length;
    if (total > MAX_JSON_BODY_SIZE) {
      throw new Error("request_body_too_large");
    }
    chunks.push(chunk);
  }
  const text = Buffer.concat(chunks).toString("utf8");
  return text ? JSON.parse(text) : {};
}

function sendJson(res, statusCode, payload) {
  res.writeHead(statusCode, {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store",
    ...securityHeaders(),
  });
  res.end(JSON.stringify(payload));
}

function sendHtml(res, statusCode, html) {
  res.writeHead(statusCode, {
    "Content-Type": "text/html; charset=utf-8",
    "Cache-Control": "no-cache",
    ...securityHeaders(),
  });
  res.end(html);
}

function securityHeaders() {
  return {
    "Content-Security-Policy":
      "default-src 'self'; img-src 'self' data: blob:; connect-src 'self' ws: wss:; style-src 'self' 'unsafe-inline'; script-src 'self'; base-uri 'self'; frame-ancestors 'none'; object-src 'none'",
    "Referrer-Policy": "no-referrer",
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Cross-Origin-Resource-Policy": "same-origin",
    "Cross-Origin-Opener-Policy": "same-origin",
  };
}

function normalizeRoomCode(roomCode) {
  const normalized = String(roomCode || DEFAULT_ROOM_CODE)
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9-]/g, "")
    .slice(0, 24);
  return normalized || DEFAULT_ROOM_CODE;
}

function normalizeNickname(value) {
  return String(value || "")
    .trim()
    .replace(/\s+/g, " ")
    .slice(0, 24);
}

function dedupeNickname(roomId, nickname) {
  const activeNames = new Set(
    [...state.sessions.values()]
      .filter((session) => session.roomId === roomId && session.online)
      .map((session) => session.nickname.toLowerCase()),
  );

  if (!activeNames.has(nickname.toLowerCase())) {
    return nickname;
  }

  let suffix = 2;
  while (activeNames.has(`${nickname} ${suffix}`.toLowerCase())) {
    suffix += 1;
  }
  return `${nickname} ${suffix}`;
}

function pickColor(seed) {
  const palette = ["#f97316", "#e11d48", "#0891b2", "#16a34a", "#7c3aed", "#ca8a04"];
  const total = [...seed].reduce((sum, char) => sum + char.charCodeAt(0), 0);
  return palette[total % palette.length];
}

function sanitizeFileName(name) {
  return String(name || "")
    .replace(/[/\\?%*:|"<>]/g, "-")
    .trim()
    .slice(0, 120);
}

function trimRoomState(room) {
  if (room.messages.length > MAX_MESSAGES_PER_ROOM) {
    room.messages = room.messages.slice(-MAX_MESSAGES_PER_ROOM);
  }
  if (room.files.length > MAX_FILES_PER_ROOM) {
    room.files = room.files.slice(-MAX_FILES_PER_ROOM);
  }
}

function guessContentType(filePath) {
  if (filePath.endsWith(".js")) return "application/javascript; charset=utf-8";
  if (filePath.endsWith(".css")) return "text/css; charset=utf-8";
  if (filePath.endsWith(".json")) return "application/json; charset=utf-8";
  if (filePath.endsWith(".svg")) return "image/svg+xml";
  if (filePath.endsWith(".png")) return "image/png";
  if (filePath.endsWith(".jpg") || filePath.endsWith(".jpeg")) return "image/jpeg";
  if (filePath.endsWith(".html")) return "text/html; charset=utf-8";
  return "application/octet-stream";
}

function getHostAddresses(currentPort) {
  const nets = networkInterfaces();
  const addresses = [];

  for (const group of Object.values(nets)) {
    for (const info of group || []) {
      if (info.internal || info.family !== "IPv4") {
        continue;
      }
      addresses.push(`http://${info.address}:${currentPort}`);
    }
  }

  return addresses.length > 0 ? addresses : [`http://127.0.0.1:${currentPort}`];
}

function pruneInactiveSessions() {
  const cutoff = Date.now() - SESSION_RETENTION_MS;
  for (const [token, session] of state.sessions.entries()) {
    const lastSeen = Date.parse(session.lastSeenAt || session.joinedAt);
    if (session.online || Number.isNaN(lastSeen) || lastSeen >= cutoff) {
      continue;
    }
    state.sessions.delete(token);
  }
}

async function shutdown(signal) {
  if (shutdownPromise) {
    return shutdownPromise;
  }

  shutdownPromise = (async () => {
  console.log(`Received ${signal}, shutting down`);
    try {
      await persistState();
    } catch (error) {
      console.error("Final state flush failed", error);
    }

    for (const session of state.sessions.values()) {
      if (session.ws && session.ws.readyState === session.ws.OPEN) {
        session.ws.close(1001, "server_shutdown");
      }
    }

    await new Promise((resolve) => {
      server.close(() => resolve());
    });
    process.exit(0);
  })();

  return shutdownPromise;
}
