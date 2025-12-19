import fs from "node:fs";
import path from "node:path";
import readline from "node:readline";
import puppeteer from "puppeteer";
import WebSocket, { WebSocketServer } from "ws";

function ask(question) {
  const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout,
  });
  return new Promise((resolve) =>
    rl.question(question, (ans) => {
      rl.close();
      resolve(ans.trim());
    })
  );
}

function parseSocketIoEvent(payload) {
  // payload例: 42["newQuestion",{...}]
  if (typeof payload !== "string") return null;
  if (!payload.startsWith("42[")) return null;

  const jsonPart = payload.slice(2); // remove leading "42"
  let arr;
  try {
    arr = JSON.parse(jsonPart);
  } catch {
    return null;
  }
  if (!Array.isArray(arr) || arr.length < 2) return null;

  const [eventName, data] = arr;
  if (typeof eventName !== "string") return null;
  return { eventName, data };
}

const url = await ask("Slido event URL を入力してください: ");
if (!url || !/^https?:\/\//.test(url)) {
  console.error("URLが不正です。例: https://app.sli.do/event/xxxxxx");
  process.exit(1);
}

const DEFAULT_WS_HOST = "127.0.0.1";
const DEFAULT_WS_PORT = 8765;

const wsHostInput = await ask(
  `配信するWebSocketのホスト名 (Enterで ${DEFAULT_WS_HOST}): `
);
const wsPortInput = await ask(
  `配信するWebSocketのポート番号 (Enterで ${DEFAULT_WS_PORT}): `
);
const wsHost = wsHostInput || DEFAULT_WS_HOST;
const parsedPort = Number.parseInt(wsPortInput, 10);
const wsPort = Number.isFinite(parsedPort) ? parsedPort : DEFAULT_WS_PORT;

const wss = new WebSocketServer({ host: wsHost, port: wsPort });
wss.on("listening", () => {
  console.log(`コメント配信用WebSocket: ws://${wsHost}:${wsPort}`);
});
wss.on("connection", (socket) => {
  socket.on("error", (err) =>
    console.warn("WebSocket client error:", err.message)
  );
});
wss.on("error", (err) => {
  console.error("WebSocket server error:", err);
  process.exitCode = 1;
});

function broadcastRecord(rec) {
  if (!rec) return;
  const data = JSON.stringify(rec);
  for (const client of wss.clients) {
    if (client.readyState !== WebSocket.OPEN) continue;
    try {
      client.send(data);
    } catch (err) {
      console.warn("WebSocket send error:", err.message);
    }
  }
}

const LOG_DIR = path.join(process.cwd(), "logs");
fs.mkdirSync(LOG_DIR, { recursive: true });
const OUT = path.join(LOG_DIR, `slido_newQuestion_${Date.now()}.ndjson`);
const out = fs.createWriteStream(OUT, { flags: "a" });

const browser = await puppeteer.launch({
  headless: false,
  defaultViewport: null,
});
const page = await browser.newPage();
const cdp = await page.target().createCDPSession();

await cdp.send("Network.enable");

const wsUrlById = new Map();

cdp.on("Network.webSocketCreated", (ev) => {
  wsUrlById.set(ev.requestId, ev.url);
});

// Slidoのstream-sioだけに絞る（必要なら緩める）
function isSlidoStream(requestId) {
  const u = wsUrlById.get(requestId) || "";
  return (
    u.includes("app.sli.do") &&
    u.includes("stream-sio") &&
    u.includes("transport=websocket")
  );
}

cdp.on("Network.webSocketFrameReceived", (ev) => {
  if (!isSlidoStream(ev.requestId)) return;
  if (ev.response.opcode !== 1) return; // text only

  const parsed = parseSocketIoEvent(ev.response.payloadData);
  if (!parsed) return;

  if (parsed.eventName !== "newQuestion") return;

  // あなたの例の構造に合わせて必要情報だけ取り出す
  const q = parsed.data?.params;
  if (!q) return;

  const rec = {
    ts_local: new Date().toISOString(),
    ws_url: wsUrlById.get(ev.requestId) || null,
    event: parsed.eventName,

    // 取りたい代表フィールド
    event_id: q.event_id,
    event_question_id: q.event_question_id,
    text: q.text,
    text_formatted: q.text_formatted,
    is_comment: q.attrs?.is_comment ?? null,
    is_anonymous: q.is_anonymous ?? null,
    is_public: q.is_public ?? null,
    date_created: q.date_created ?? null,
    date_updated: q.date_updated ?? null,
  };

  out.write(JSON.stringify(rec, null, 0) + "\n");
  broadcastRecord(rec);
});

await page.goto(url, { waitUntil: "domcontentloaded" });

console.log(`Logging newQuestion only. Output: ${OUT}`);
console.log("終了: Ctrl+C");

process.on("SIGINT", async () => {
  try {
    out.end();
  } catch {}
  try {
    await browser.close();
  } catch {}
  try {
    wss.close();
  } catch {}
  process.exit(0);
});
