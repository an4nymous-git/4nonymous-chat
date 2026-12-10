// worker.js
import { DurableObject } from "cloudflare:workers";

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);

    // مسیر WebSocket برای هر روم
    if (url.pathname.startsWith("/ws/")) {
      const roomName = decodeURIComponent(url.pathname.slice(4)).trim().slice(0, 30);
      if (!roomName) {
        return new Response("Room name is required", { status: 400 });
      }
      // دریافت یا ساخت Durable Object برای روم مشخص
      const id = env.CHAT_ROOM.idFromName(roomName);
      const stub = env.CHAT_ROOM.get(id);
      return stub.fetch(request);
    }

    // صفحه اصلی (رابط کاربری)
    const initialRoom = (url.searchParams.get("room") || "").trim().slice(0, 30);
    return new Response(getHTML(initialRoom), {
      headers: { "Content-Type": "text/html; charset=utf-8" },
    });
  },
};

// ==========================================
// کلاس Durable Object برای مدیریت هر روم
// ==========================================
export class ChatRoom extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    // بازیابی نشست‌ها پس از بیدار شدن از Hibernation
    this.sessions = new Map();
    this.ctx.storage.sql.exec(
      "CREATE TABLE IF NOT EXISTS messages (id TEXT PRIMARY KEY, username TEXT NOT NULL, text TEXT NOT NULL, time INTEGER NOT NULL)"
    );
  }

  async fetch(request) {
    const upgradeHeader = request.headers.get("Upgrade");
    if (!upgradeHeader || upgradeHeader !== "websocket") {
      return new Response("Expected Upgrade: websocket", { status: 426 });
    }

    const webSocketPair = new WebSocketPair();
    const [client, server] = Object.values(webSocketPair);

    // پذیرش WebSocket با قابلیت Hibernation
    this.ctx.acceptWebSocket(server);

    // تولید شناسه یکتا برای این اتصال
    const sessionId = crypto.randomUUID();
    server.serializeAttachment({ sessionId, username: "ناشناس" }); // ذخیره متادیتا برای بعد از Hibernation

    this.sessions.set(server, { sessionId, username: "ناشناس" });

    const response = new Response(null, { status: 101, webSocket: client });
    queueMicrotask(() => this.sendHistory(server));
    return response;
  }

  getSession(ws) {
    let session = this.sessions.get(ws);
    if (!session) {
      const attachment = ws.deserializeAttachment();
      if (!attachment) return null;
      session = {
        sessionId: attachment.sessionId,
        username: attachment.username || "ناشناس",
      };
      this.sessions.set(ws, session);
    }
    return session;
  }

  sendHistory(ws) {
    try {
      const rows = this.ctx.storage.sql
        .exec("SELECT id, username, text, time FROM messages ORDER BY time DESC LIMIT 50")
        .toArray()
        .reverse();
      for (const row of rows) {
        ws.send(JSON.stringify({
          type: "chat",
          id: row.id,
          username: row.username,
          text: row.text,
          time: row.time,
        }));
      }
    } catch {
      // Persistence may be unavailable in an old deployment until migration completes.
    }
  }

  // هندل کردن پیام‌های دریافتی
  async webSocketMessage(ws, message) {
    let data;
    try {
      data = JSON.parse(message);
    } catch {
      return; // پیام نامعتبر
    }

    const session = this.getSession(ws);
    if (!session) return;

    // تنظیم نام کاربری
    if (data.type === "set-name") {
      const name = (data.name || "").trim().slice(0, 20) || "ناشناس";
      session.username = name;
      ws.serializeAttachment({
        sessionId: session.sessionId,
        username: name,
      });
      this.broadcastSystem(`${name} وارد روم شد`, ws);
      this.updateUserList();
      return;
    }

    // ارسال پیام چت
    if (data.type === "chat" && data.text) {
      const text = data.text.trim().slice(0, 500);
      if (!text) return;

      const time = Date.now();
      const id = crypto.randomUUID();
      const payload = JSON.stringify({
        type: "chat",
        id: id,
        username: session.username,
        text: text,
        time: time,
      });

      this.ctx.storage.sql.exec(
        "INSERT OR REPLACE INTO messages (id, username, text, time) VALUES (?, ?, ?, ?)",
        id,
        session.username,
        text,
        time
      );
      this.ctx.storage.sql.exec(
        "DELETE FROM messages WHERE time NOT IN (SELECT time FROM messages ORDER BY time DESC LIMIT 100)"
      );

      // ارسال به همه کلاینت‌های متصل
      for (const clientWs of this.ctx.getWebSockets()) {
        try {
          clientWs.send(payload);
        } catch {
          // اتصال ممکن است بسته شده باشد
        }
      }
    }
  }

  // هنگام بسته شدن اتصال
  async webSocketClose(ws) {
    const session = this.getSession(ws);
    if (session) {
      this.broadcastSystem(`${session.username} روم را ترک کرد`, ws);
      this.sessions.delete(ws);
      this.updateUserList();
    }
  }

  async webSocketError(ws) {
    await this.webSocketClose(ws);
  }

  // ارسال پیام سیستمی به همه به جز فرستنده (اختیاری)
  broadcastSystem(text, exceptWs = null) {
    const payload = JSON.stringify({
      type: "system",
      text: text,
      time: Date.now(),
    });
    for (const ws of this.ctx.getWebSockets()) {
      if (ws !== exceptWs) {
        try { ws.send(payload); } catch {}
      }
    }
  }

  // به‌روزرسانی لیست کاربران آنلاین
  updateUserList() {
    const sockets = this.ctx.getWebSockets();
    const users = sockets
      .map(ws => this.getSession(ws))
      .filter(Boolean)
      .map(session => session.username);
    const payload = JSON.stringify({
      type: "user-list",
      users: users,
    });
    for (const ws of sockets) {
      try { ws.send(payload); } catch {}
    }
  }
}

// ==========================================
// رابط کاربری (HTML/CSS/JS)
// ==========================================
function getHTML(initialRoom = "") {
  return `<!DOCTYPE html>
<html lang="fa" dir="rtl">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>چت ناشناس</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body {
      font-family: system-ui, -apple-system, 'Segoe UI', Tahoma, sans-serif;
      background: #0f172a;
      color: #e2e8f0;
      height: 100vh;
      display: flex;
      justify-content: center;
      align-items: center;
      padding: 16px;
    }
    .container {
      width: 100%;
      max-width: 900px;
      background: #1e293b;
      border-radius: 24px;
      box-shadow: 0 20px 40px rgba(0,0,0,0.5);
      display: flex;
      flex-direction: column;
      height: 90vh;
      overflow: hidden;
      border: 1px solid #334155;
    }
    .header {
      padding: 16px 20px;
      background: #0f172a;
      border-bottom: 1px solid #334155;
      display: flex;
      justify-content: space-between;
      align-items: center;
      flex-wrap: wrap;
      gap: 12px;
    }
    .header h1 { font-size: 1.1rem; font-weight: 500; color: #f1f5f9; }
    .room-info { font-size: 0.8rem; color: #94a3b8; }
    .room-info strong { color: #38bdf8; }
    #user-list { font-size: 0.75rem; color: #94a3b8; }
    
    .setup-panel {
      padding: 24px;
      display: flex;
      flex-direction: column;
      gap: 16px;
      background: #1e293b;
      flex: 1;
      justify-content: center;
      align-items: center;
      text-align: center;
    }
    .setup-panel input {
      padding: 12px 16px;
      border-radius: 12px;
      border: 1px solid #475569;
      background: #0f172a;
      color: white;
      font-size: 1rem;
      width: 100%;
      max-width: 300px;
      outline: none;
      transition: border 0.2s;
    }
    .setup-panel input:focus { border-color: #38bdf8; }
    .btn {
      padding: 12px 24px;
      border-radius: 12px;
      border: none;
      background: #38bdf8;
      color: #0f172a;
      font-weight: 600;
      font-size: 1rem;
      cursor: pointer;
      transition: background 0.2s, transform 0.1s;
      width: 100%;
      max-width: 300px;
    }
    .btn:hover { background: #7dd3fc; }
    .btn:active { transform: scale(0.98); }
    .btn-outline {
      background: transparent;
      border: 1px solid #475569;
      color: #e2e8f0;
    }
    .btn-outline:hover { background: #334155; }

    .chat-area {
      display: none;
      flex: 1;
      flex-direction: column;
      overflow: hidden;
    }
    .messages {
      flex: 1;
      overflow-y: auto;
      padding: 16px 20px;
      display: flex;
      flex-direction: column;
      gap: 8px;
      scroll-behavior: smooth;
    }
    .message {
      max-width: 80%;
      padding: 10px 14px;
      border-radius: 16px;
      font-size: 0.9rem;
      line-height: 1.5;
      word-break: break-word;
      animation: fadeIn 0.2s ease;
    }
    .message-self {
      align-self: flex-end;
      background: #0ea5e9;
      color: white;
      border-bottom-right-radius: 4px;
    }
    .message-other {
      align-self: flex-start;
      background: #334155;
      color: #f1f5f9;
      border-bottom-left-radius: 4px;
    }
    .message-system {
      align-self: center;
      background: transparent;
      color: #64748b;
      font-size: 0.75rem;
      padding: 4px 8px;
      font-style: italic;
    }
    .message .sender {
      font-size: 0.7rem;
      font-weight: 600;
      margin-bottom: 2px;
      opacity: 0.8;
    }
    .message-self .sender { color: #bae6fd; }
    .message-other .sender { color: #94a3b8; }

    .input-area {
      display: flex;
      padding: 12px 16px;
      background: #0f172a;
      border-top: 1px solid #334155;
      gap: 8px;
    }
    .input-area input {
      flex: 1;
      padding: 12px 16px;
      border-radius: 24px;
      border: 1px solid #334155;
      background: #1e293b;
      color: white;
      font-size: 0.95rem;
      outline: none;
    }
    .input-area input:focus { border-color: #38bdf8; }
    .input-area button {
      padding: 12px 20px;
      border-radius: 24px;
      border: none;
      background: #38bdf8;
      color: #0f172a;
      font-weight: 600;
      cursor: pointer;
      transition: background 0.2s;
    }
    .input-area button:hover { background: #7dd3fc; }

    @keyframes fadeIn {
      from { opacity: 0; transform: translateY(4px); }
      to { opacity: 1; transform: translateY(0); }
    }
    .hidden { display: none !important; }
  </style>
</head>
<body>
  <div class="container">
    <div class="header">
      <h1>💬 چت ناشناس</h1>
      <div class="room-info" id="room-display"></div>
      <div id="user-list"></div>
    </div>

    <!-- پنل ساخت/ورود به روم -->
    <div class="setup-panel" id="setup-panel">
      <h2 style="font-size:1.2rem; color:#f1f5f9;">به چت خوش آمدید</h2>
      <p style="color:#94a3b8; font-size:0.85rem;">یک نام و نام روم انتخاب کنید</p>
      <input type="text" id="username-input" placeholder="نام شما (مثلاً علی)" maxlength="20" value="">
      <input type="text" id="room-input" placeholder="نام روم (مثلاً دوستان)" maxlength="30" value="${initialRoom.replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c])}">
      <button class="btn" id="join-btn">ورود به روم</button>
      <button class="btn btn-outline" id="random-btn">روم تصادفی</button>
    </div>

    <!-- ناحیه چت -->
    <div class="chat-area" id="chat-area">
      <div class="messages" id="messages"></div>
      <div class="input-area">
        <input type="text" id="message-input" placeholder="پیام خود را بنویسید..." maxlength="500" autocomplete="off">
        <button id="send-btn">ارسال</button>
      </div>
    </div>
  </div>

  <script>
    let ws = null;
    let currentUsername = "";
    let currentRoom = "";
    let reconnectTimer = null;
    let reconnectAttempt = 0;
    const seenMessageIds = new Set();

    const setupPanel = document.getElementById("setup-panel");
    const chatArea = document.getElementById("chat-area");
    const messagesEl = document.getElementById("messages");
    const messageInput = document.getElementById("message-input");
    const sendBtn = document.getElementById("send-btn");
    const joinBtn = document.getElementById("join-btn");
    const randomBtn = document.getElementById("random-btn");
    const usernameInput = document.getElementById("username-input");
    const roomInput = document.getElementById("room-input");
    const roomDisplay = document.getElementById("room-display");
    const userListEl = document.getElementById("user-list");

    function showChat() {
      setupPanel.style.display = "none";
      chatArea.style.display = "flex";
      roomDisplay.innerHTML = 'روم: <strong>' + escapeHtml(currentRoom) + '</strong>';
    }

    function escapeHtml(text) {
      const div = document.createElement("div");
      div.textContent = text;
      return div.innerHTML;
    }

    function addMessage(text, type = "other", sender = null) {
      const div = document.createElement("div");
      div.className = "message message-" + type;
      let html = "";
      if (sender && type !== "system") {
        html += '<div class="sender">' + escapeHtml(sender) + '</div>';
      }
      html += escapeHtml(text);
      div.innerHTML = html;
      messagesEl.appendChild(div);
      messagesEl.scrollTop = messagesEl.scrollHeight;
    }

    function addSystemMessage(text) {
      addMessage(text, "system");
    }

    function connect(room, username) {
      clearTimeout(reconnectTimer);
      if (ws) ws.close();

      currentUsername = username;
      currentRoom = room;
      const protocol = location.protocol === "https:" ? "wss:" : "ws:";
      const wsUrl = protocol + "//" + location.host + "/ws/" + encodeURIComponent(room);
      
      const socket = new WebSocket(wsUrl);
      ws = socket;

      socket.onopen = () => {
        if (ws !== socket) return;
        reconnectAttempt = 0;
        // ارسال نام کاربری
        socket.send(JSON.stringify({ type: "set-name", name: username }));
        showChat();
        addSystemMessage("به روم متصل شدید");
      };

      socket.onmessage = (event) => {
        if (ws !== socket) return;
        try {
          const data = JSON.parse(event.data);
          if (data.type === "chat") {
            if (data.id && seenMessageIds.has(data.id)) return;
            if (data.id) {
              seenMessageIds.add(data.id);
              if (seenMessageIds.size > 100) {
                seenMessageIds.delete(seenMessageIds.values().next().value);
              }
            }
            const isSelf = data.username === currentUsername;
            addMessage(data.text, isSelf ? "self" : "other", data.username);
          } else if (data.type === "system") {
            addSystemMessage(data.text);
          } else if (data.type === "user-list") {
            userListEl.textContent = "👥 " + data.users.join("، ");
          }
        } catch (e) {}
      };

      socket.onclose = () => {
        if (ws !== socket) return;
        addSystemMessage("اتصال قطع شد");
        const delay = Math.min(1000 * (2 ** reconnectAttempt), 30000);
        reconnectAttempt += 1;
        reconnectTimer = setTimeout(() => connect(room, username), delay);
      };

      socket.onerror = () => socket.close();
    }

    function sendMessage() {
      const text = messageInput.value.trim();
      if (!text || !ws || ws.readyState !== WebSocket.OPEN) return;
      ws.send(JSON.stringify({ type: "chat", text: text }));
      messageInput.value = "";
      messageInput.focus();
    }

    joinBtn.onclick = () => {
      const username = usernameInput.value.trim() || "ناشناس";
      const room = roomInput.value.trim() || "عمومی";
      if (!room) {
        alert("لطفاً نام روم را وارد کنید");
        return;
      }
      const shareUrl = new URL(location.href);
      shareUrl.searchParams.set("room", room);
      history.replaceState({}, "", shareUrl);
      connect(room, username);
    };

    randomBtn.onclick = () => {
      const randomRoom = "room-" + Math.random().toString(36).substring(2, 8);
      roomInput.value = randomRoom;
      const username = usernameInput.value.trim() || "ناشناس";
      connect(randomRoom, username);
    };

    sendBtn.onclick = sendMessage;
    messageInput.addEventListener("keydown", (e) => {
      if (e.key === "Enter" && !e.shiftKey) {
        e.preventDefault();
        sendMessage();
      }
    });
  </script>
</body>
</html>`;
}
