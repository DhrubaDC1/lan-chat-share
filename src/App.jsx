import { startTransition, useEffect, useEffectEvent, useRef, useState } from "react";
import QRCode from "qrcode";

const initialRoom = {
  room: null,
  users: [],
  messages: [],
  files: [],
  limits: null,
};

export default function App() {
  const [config, setConfig] = useState(null);
  const [roomState, setRoomState] = useState(initialRoom);
  const [session, setSession] = useState(null);
  const [nickname, setNickname] = useState("");
  const [roomCode, setRoomCode] = useState("");
  const [messageText, setMessageText] = useState("");
  const [typingUsers, setTypingUsers] = useState([]);
  const [connectionState, setConnectionState] = useState("connecting");
  const [joinError, setJoinError] = useState("");
  const [uploadStates, setUploadStates] = useState({});
  const [qrDataUrl, setQrDataUrl] = useState("");
  const [lastAck, setLastAck] = useState("");
  const [sendError, setSendError] = useState("");
  const [isSendingMessage, setIsSendingMessage] = useState(false);

  const wsRef = useRef(null);
  const reconnectTimeoutRef = useRef(null);
  const typingTimeoutRef = useRef(null);
  const uploadInputRef = useRef(null);
  const messageListRef = useRef(null);
  const timelineCountRef = useRef(0);

  useEffect(() => {
    let cancelled = false;

    fetch("/api/config")
      .then(async (response) => {
        if (!response.ok) {
          throw new Error("Failed to load config");
        }
        return response.json();
      })
      .then((payload) => {
        if (cancelled) {
          return;
        }
        setConfig(payload);
        setRoomCode(payload.defaultRoomCode);
        setConnectionState("idle");
      })
      .catch((error) => {
        console.error(error);
        if (!cancelled) {
          setConnectionState("offline");
        }
      });

    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    const joinUrl = config?.hostAddresses?.[0];
    if (!joinUrl) {
      return;
    }

    QRCode.toDataURL(joinUrl, {
      margin: 1,
      width: 280,
      color: {
        dark: "#052e2b",
        light: "#f7f6ef",
      },
    })
      .then(setQrDataUrl)
      .catch((error) => console.error("QR generation failed", error));
  }, [config]);

  useEffect(() => {
    const node = messageListRef.current;
    if (!node) {
      return;
    }

    const nextCount = roomState.messages.length + roomState.files.length;
    const hasNewItems = nextCount > timelineCountRef.current;
    timelineCountRef.current = nextCount;

    requestAnimationFrame(() => {
      node.scrollTo({
        top: node.scrollHeight,
        behavior: hasNewItems ? "smooth" : "auto",
      });
    });
  }, [roomState.messages.length, roomState.files.length]);

  useEffect(() => {
    return () => {
      if (reconnectTimeoutRef.current) {
        clearTimeout(reconnectTimeoutRef.current);
      }
      if (typingTimeoutRef.current) {
        clearTimeout(typingTimeoutRef.current);
      }
      if (wsRef.current) {
        wsRef.current.close(1000, "component_unmount");
        wsRef.current = null;
      }
    };
  }, []);

  const applyRoomEvent = useEffectEvent((event) => {
    startTransition(() => {
      setRoomState((current) => {
        switch (event.type) {
          case "room.snapshot":
            return event.payload;
          case "presence.joined":
            return {
              ...current,
              users: upsertUser(current.users, event.payload),
            };
          case "presence.left":
            return {
              ...current,
              users: current.users.filter((user) => user.token !== event.payload.token),
            };
          case "message.created":
            return {
              ...current,
              messages: upsertMessage(current.messages, event.payload),
            };
          case "file.upload_started":
            return {
              ...current,
              files: upsertFile(current.files, event.payload),
            };
          case "file.upload_progress":
            return {
              ...current,
              files: current.files.map((file) =>
                file.id === event.payload.id
                  ? { ...file, bytesReceived: event.payload.bytesReceived }
                  : file,
              ),
            };
          case "file.upload_completed":
            return {
              ...current,
              files: upsertFile(current.files, event.payload),
            };
          case "file.upload_failed":
            return {
              ...current,
              files: current.files.filter((file) => file.id !== event.payload.id),
            };
          default:
            return current;
        }
      });

      if (event.type === "typing.updated") {
        setTypingUsers((current) => {
          const filtered = current.filter((entry) => entry.nickname !== event.payload.nickname);
          return event.payload.typing
            ? [...filtered, event.payload]
            : filtered;
        });
      }

      if (event.type === "message.ack") {
        setLastAck(event.payload.messageId);
      }
    });
  });

  const connectSocket = useEffectEvent((activeSession, delay = 0) => {
    if (!activeSession) {
      return;
    }

    if (reconnectTimeoutRef.current) {
      clearTimeout(reconnectTimeoutRef.current);
    }

    reconnectTimeoutRef.current = setTimeout(() => {
      const protocol = window.location.protocol === "https:" ? "wss" : "ws";
      const url = `${protocol}://${window.location.host}/ws?token=${activeSession.token}`;
      const socket = new WebSocket(url);
      wsRef.current = socket;
      setConnectionState("connecting");

      socket.onopen = () => {
        setConnectionState("connected");
      };

      socket.onmessage = (message) => {
        const payload = JSON.parse(message.data);
        applyRoomEvent(payload);
      };

      socket.onclose = () => {
        wsRef.current = null;
        setConnectionState("reconnecting");
        connectSocket(activeSession, 1000);
      };

      socket.onerror = () => {
        setConnectionState("reconnecting");
      };
    }, delay);
  });

  async function handleJoin(event) {
    event.preventDefault();
    setJoinError("");

    try {
      const response = await fetch("/api/rooms/join", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ nickname, roomCode }),
      });

      if (!response.ok) {
        throw new Error("Join failed");
      }

      const payload = await response.json();
      setSession(payload.session);
      setRoomState(payload.room);
      setTypingUsers([]);
      setSendError("");
      connectSocket(payload.session);
    } catch (error) {
      console.error(error);
      setJoinError("Could not join the room. Check the host and try again.");
    }
  }

  async function sendMessage(event) {
    event.preventDefault();

    if (!session || !messageText.trim() || isSendingMessage) {
      return;
    }

    const text = messageText.trim();
    setIsSendingMessage(true);
    setSendError("");

    try {
      const response = await fetch(`/api/rooms/${session.roomId}/messages`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Authorization: `Bearer ${session.token}`,
        },
        body: JSON.stringify({ text }),
      });

      if (!response.ok) {
        throw new Error("Message send failed");
      }

      const payload = await response.json();
      setRoomState((current) => ({
        ...current,
        messages: upsertMessage(current.messages, payload.message),
      }));
      setLastAck(payload.message.id);
      setMessageText("");
      sendTyping(false);
    } catch (error) {
      console.error(error);
      setSendError("Message could not be sent. Retrying the room connection may help.");
    } finally {
      setIsSendingMessage(false);
    }
  }

  function handleTyping(value) {
    setMessageText(value);
    sendTyping(Boolean(value.trim()));

    if (typingTimeoutRef.current) {
      clearTimeout(typingTimeoutRef.current);
    }

    typingTimeoutRef.current = setTimeout(() => sendTyping(false), 1200);
  }

  function sendTyping(typing) {
    if (!wsRef.current || wsRef.current.readyState !== WebSocket.OPEN) {
      return;
    }
    wsRef.current.send(JSON.stringify({ type: "typing.update", payload: { typing } }));
  }

  async function handleFiles(event) {
    const files = [...(event.target.files || [])];
    if (!session || files.length === 0) {
      return;
    }

    for (const file of files) {
      await uploadFile(file);
    }

    if (uploadInputRef.current) {
      uploadInputRef.current.value = "";
    }
  }

  function uploadFile(file) {
    return new Promise((resolve) => {
      const xhr = new XMLHttpRequest();
      const uploadId = `${file.name}-${file.size}-${Date.now()}`;

      xhr.open("POST", `/api/rooms/${session.roomId}/files`);
      xhr.setRequestHeader("Authorization", `Bearer ${session.token}`);
      xhr.setRequestHeader("x-file-name", encodeURIComponent(file.name));
      xhr.setRequestHeader("x-file-size", String(file.size));
      xhr.setRequestHeader("x-file-type", file.type || "application/octet-stream");

      xhr.upload.onprogress = (progressEvent) => {
        if (!progressEvent.lengthComputable) {
          return;
        }
        setUploadStates((current) => ({
          ...current,
          [uploadId]: {
            name: file.name,
            loaded: progressEvent.loaded,
            total: progressEvent.total,
          },
        }));
      };

      xhr.onload = () => {
        if (xhr.status < 200 || xhr.status >= 300) {
          setUploadStates((current) => ({
            ...current,
            [uploadId]: {
              name: file.name,
              loaded: 0,
              total: file.size,
              failed: true,
            },
          }));
          resolve();
          return;
        }
        setUploadStates((current) => {
          const next = { ...current };
          delete next[uploadId];
          return next;
        });
        resolve();
      };

      xhr.onerror = () => {
        setUploadStates((current) => ({
          ...current,
          [uploadId]: {
            name: file.name,
            loaded: 0,
            total: file.size,
            failed: true,
          },
        }));
        resolve();
      };

      xhr.send(file);
    });
  }

  const joinUrl = config?.hostAddresses?.[0] || window.location.origin;
  const timeline = [...roomState.messages.map((message) => ({ kind: "message", item: message }))]
    .concat(roomState.files.map((file) => ({ kind: "file", item: file })))
    .sort((left, right) => {
      const leftTime = left.item.completedAt || left.item.createdAt;
      const rightTime = right.item.completedAt || right.item.createdAt;
      return new Date(leftTime).getTime() - new Date(rightTime).getTime();
    });

  if (session) {
    return (
      <div className="chat-shell">
        <header className="chat-header">
          <div>
            <p className="eyebrow">Room</p>
            <h1>{roomState.room?.code || config?.defaultRoomCode || "localchat"}</h1>
          </div>
          <div className="chat-header-actions">
            <span className={`status-pill is-${connectionState}`}>{connectionState}</span>
            <span className="chat-stat">{roomState.users.length} online</span>
            <button type="button" onClick={() => uploadInputRef.current?.click()}>
              Send file
            </button>
            <input
              ref={uploadInputRef}
              className="hidden-input"
              type="file"
              multiple
              onChange={handleFiles}
            />
          </div>
        </header>

        <main className="chat-main">
          <div className="timeline" ref={messageListRef}>
            {timeline.map((entry) =>
              entry.kind === "message" ? (
                <article className="bubble" key={entry.item.id}>
                  <div className="bubble-meta">
                    <span style={{ color: entry.item.sender.color }}>{entry.item.sender.nickname}</span>
                    <time>{formatClock(entry.item.createdAt)}</time>
                  </div>
                  <p>{entry.item.text}</p>
                </article>
              ) : (
                <article className="bubble is-file" key={entry.item.id}>
                  <div className="bubble-meta">
                    <span style={{ color: entry.item.uploader.color }}>{entry.item.uploader.nickname}</span>
                    <time>{formatClock(entry.item.createdAt)}</time>
                  </div>
                  <p>{entry.item.name}</p>
                  <div className="file-meta">
                    <span>{formatBytes(entry.item.size)}</span>
                    {entry.item.status === "completed" ? (
                      <a
                        href={`/api/rooms/${session.roomId}/files/${entry.item.id}?token=${session.token}`}
                        target="_blank"
                        rel="noreferrer"
                      >
                        Download
                      </a>
                    ) : (
                      <span>
                        Uploading {Math.round(((entry.item.bytesReceived || 0) / entry.item.size) * 100)}%
                      </span>
                    )}
                  </div>
                </article>
              ),
            )}
          </div>

          <div className="composer-card">
            {typingUsers.length > 0 && (
              <div className="typing-row">
                {typingUsers.map((entry) => entry.nickname).join(", ")} typing
              </div>
            )}

            {Object.values(uploadStates).length > 0 && (
              <div className="upload-inline-list">
                {Object.values(uploadStates).map((upload) => (
                  <div className="upload-inline" key={`${upload.name}-${upload.total}`}>
                    <strong>{upload.name}</strong>
                    <div className="progress-track">
                      <span
                        className={`progress-bar${upload.failed ? " is-failed" : ""}`}
                        style={{
                          width: `${Math.max(6, Math.round((upload.loaded / upload.total) * 100))}%`,
                        }}
                      />
                    </div>
                    <p>
                      {upload.failed
                        ? "Upload failed"
                        : `${formatBytes(upload.loaded)} / ${formatBytes(upload.total)}`}
                    </p>
                  </div>
                ))}
              </div>
            )}

            <form className="composer is-chat-only" onSubmit={sendMessage}>
              <textarea
                value={messageText}
                onChange={(event) => handleTyping(event.target.value)}
                onKeyDown={(event) => {
                  if (event.key === "Enter" && !event.shiftKey) {
                    event.preventDefault();
                    void sendMessage(event);
                  }
                }}
                placeholder="Write something short and fast."
                maxLength={roomState.limits?.maxMessageLength || 4000}
              />
              <button type="submit" disabled={isSendingMessage || !messageText.trim()}>
                {isSendingMessage ? "Sending..." : "Send"}
              </button>
            </form>

            <div className="composer-meta">
              <span>{roomState.files.filter((file) => file.status === "completed").length} shared files</span>
              {lastAck && <span>last message saved</span>}
              {sendError && <span className="error-text">{sendError}</span>}
            </div>
          </div>
        </main>
      </div>
    );
  }

  return (
    <div className="shell">
      <aside className="hero-panel">
        <div className="hero-copy">
          <p className="eyebrow">LAN-hosted chat and file relay</p>
          <h1>Lan Chat Share</h1>
          <p className="hero-text">
            One machine hosts the room. Everyone else joins in a browser on the same
            network and gets live chat, resumable downloads, and streamed uploads.
          </p>
        </div>

        {config && (
          <div className="host-card">
            <div>
              <p className="card-label">Join URL</p>
              <strong>{joinUrl}</strong>
            </div>
            <div>
              <p className="card-label">Room code</p>
              <strong>{config.defaultRoomCode}</strong>
            </div>
            <div>
              <p className="card-label">Limits</p>
              <span>
                {formatBytes(config.limits.maxFileSize)} max file ·{" "}
                {formatBytes(config.limits.roomStorageLimit)} room quota
              </span>
            </div>
          </div>
        )}

        {qrDataUrl && (
          <div className="qr-card">
            <img src={qrDataUrl} alt="Join URL QR code" />
            <p>Scan from another device on the same Wi‑Fi.</p>
          </div>
        )}

        <form className="join-card" onSubmit={handleJoin}>
          <label>
            Nickname
            <input
              value={nickname}
              onChange={(event) => setNickname(event.target.value)}
              placeholder="North desk"
              maxLength={24}
              required
            />
          </label>
          <label>
            Room code
            <input
              value={roomCode}
              onChange={(event) => setRoomCode(event.target.value)}
              maxLength={24}
              required
            />
          </label>
          <button type="submit" disabled={!config}>
            Join room
          </button>
          {joinError && <p className="error-text">{joinError}</p>}
        </form>
      </aside>

      <main className="workspace">
        <header className="workspace-header">
          <div>
            <p className="eyebrow">Room</p>
            <h2>{roomState.room?.code || config?.defaultRoomCode || "localchat"}</h2>
          </div>
          <div className="header-meta">
            <span>{roomState.users.length} online</span>
            <span>{roomState.files.filter((file) => file.status === "completed").length} files</span>
            {lastAck && <span>last message saved</span>}
          </div>
        </header>

        <section className="workspace-body">
          <div className="timeline-panel">
            <div className="panel-title-row">
              <h3>Live room</h3>
              <span>{timeline.length} events</span>
            </div>
            <div className="timeline" ref={messageListRef}>
              {timeline.map((entry) =>
                entry.kind === "message" ? (
                  <article className="bubble" key={entry.item.id}>
                    <div className="bubble-meta">
                      <span style={{ color: entry.item.sender.color }}>{entry.item.sender.nickname}</span>
                      <time>{formatClock(entry.item.createdAt)}</time>
                    </div>
                    <p>{entry.item.text}</p>
                  </article>
                ) : (
                  <article className="bubble is-file" key={entry.item.id}>
                    <div className="bubble-meta">
                      <span style={{ color: entry.item.uploader.color }}>{entry.item.uploader.nickname}</span>
                      <time>{formatClock(entry.item.createdAt)}</time>
                    </div>
                    <p>{entry.item.name}</p>
                    <div className="file-meta">
                      <span>{formatBytes(entry.item.size)}</span>
                      {entry.item.status === "completed" && session ? (
                        <a
                          href={`/api/rooms/${session.roomId}/files/${entry.item.id}?token=${session.token}`}
                          target="_blank"
                          rel="noreferrer"
                        >
                          Download
                        </a>
                      ) : (
                        <span>
                          {entry.item.status === "completed"
                            ? "Join to download"
                            : `Uploading ${Math.round(((entry.item.bytesReceived || 0) / entry.item.size) * 100)}%`}
                        </span>
                      )}
                    </div>
                  </article>
                ),
              )}
            </div>

            {typingUsers.length > 0 && (
              <div className="typing-row">
                {typingUsers.map((entry) => entry.nickname).join(", ")} typing
              </div>
            )}

            {session && (
              <form className="composer" onSubmit={sendMessage}>
                <textarea
                  value={messageText}
                  onChange={(event) => handleTyping(event.target.value)}
                  placeholder="Write something short and fast."
                  maxLength={roomState.limits?.maxMessageLength || 4000}
                />
                <button type="submit">Send</button>
              </form>
            )}
          </div>

          <aside className="sidebar">
            <section className="side-card">
              <div className="panel-title-row">
                <h3>People</h3>
                <span>{roomState.users.length}</span>
              </div>
              <div className="user-list">
                {roomState.users.map((user) => (
                  <div className="user-row" key={user.token}>
                    <span className="avatar-dot" style={{ backgroundColor: user.color }} />
                    <div>
                      <strong>{user.nickname}</strong>
                      <p>{user.token === session?.token ? "You" : "Online"}</p>
                    </div>
                  </div>
                ))}
              </div>
            </section>

            <section className="side-card">
              <div className="panel-title-row">
                <h3>Uploads</h3>
                <span>{Object.keys(uploadStates).length}</span>
              </div>
              <div className="upload-list">
                {Object.entries(uploadStates).length === 0 && <p>No local uploads in flight.</p>}
                {Object.values(uploadStates).map((upload) => (
                  <div className="upload-row" key={`${upload.name}-${upload.total}`}>
                    <strong>{upload.name}</strong>
                    <div className="progress-track">
                      <span
                        className={`progress-bar${upload.failed ? " is-failed" : ""}`}
                        style={{
                          width: `${Math.max(6, Math.round((upload.loaded / upload.total) * 100))}%`,
                        }}
                      />
                    </div>
                    <p>
                      {upload.failed
                        ? "Upload failed"
                        : `${formatBytes(upload.loaded)} / ${formatBytes(upload.total)}`}
                    </p>
                  </div>
                ))}
              </div>
            </section>

            <section className="side-card">
              <div className="panel-title-row">
                <h3>Host endpoints</h3>
              </div>
              <div className="endpoint-list">
                {(config?.hostAddresses || []).map((address) => (
                  <code key={address}>{address}</code>
                ))}
              </div>
            </section>
          </aside>
        </section>
      </main>
    </div>
  );
}

function upsertUser(users, nextUser) {
  const withoutCurrent = users.filter((user) => user.token !== nextUser.token);
  return [...withoutCurrent, nextUser].sort((left, right) =>
    left.nickname.localeCompare(right.nickname),
  );
}

function upsertMessage(messages, nextMessage) {
  const withoutCurrent = messages.filter((message) => message.id !== nextMessage.id);
  return [...withoutCurrent, nextMessage].sort((left, right) =>
    new Date(left.createdAt).getTime() - new Date(right.createdAt).getTime(),
  );
}

function upsertFile(files, nextFile) {
  const withoutCurrent = files.filter((file) => file.id !== nextFile.id);
  return [...withoutCurrent, nextFile].sort((left, right) =>
    new Date(left.createdAt).getTime() - new Date(right.createdAt).getTime(),
  );
}

function formatClock(value) {
  return new Date(value).toLocaleTimeString([], {
    hour: "2-digit",
    minute: "2-digit",
  });
}

function formatBytes(bytes) {
  if (!bytes) {
    return "0 B";
  }
  const units = ["B", "KB", "MB", "GB"];
  const order = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
  const amount = bytes / 1024 ** order;
  return `${amount.toFixed(amount >= 10 || order === 0 ? 0 : 1)} ${units[order]}`;
}
