// The listener's own limits: an admission hook, a frame cap, and a handshake
// that does not wait forever.  Raw sockets, because these are HTTP/WebSocket
// facts rather than posipaki ones.

import net from "node:net";
import crypto from "node:crypto";

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const ok = (label, cond) => console.log(cond ? `ok   ${label}` : `FAIL ${label}`);

function upgrade(port, extraHeaders = "") {
  return new Promise((resolve, reject) => {
    const socket = net.connect(port, "127.0.0.1", () => {
      const key = crypto.randomBytes(16).toString("base64");
      socket.write(
        `GET / HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\n` +
          "Upgrade: websocket\r\nConnection: Upgrade\r\n" +
          `Sec-WebSocket-Key: ${key}\r\nSec-WebSocket-Version: 13\r\n` +
          `${extraHeaders}\r\n`,
      );
    });
    let data = Buffer.alloc(0);
    socket.on("data", (chunk) => {
      data = Buffer.concat([data, chunk]);
      if (data.includes("\r\n\r\n")) resolve({ socket, head: data.toString("latin1") });
    });
    socket.on("error", reject);
    setTimeout(() => reject(new Error(`timeout on ${port}`)), 2000);
  });
}

const denied = await upgrade(8094);
ok("an upgrade without the token is refused", denied.head.startsWith("HTTP/1.1 403"));
denied.socket.destroy();

const allowed = await upgrade(8094, "x-token: secret\r\n");
ok("an upgrade with the token is accepted", allowed.head.startsWith("HTTP/1.1 101"));
allowed.socket.destroy();

const live = await upgrade(8099);
// A masked text frame that announces 2 MB and sends none of it.
const header = Buffer.alloc(2 + 8 + 4);
header[0] = 0x81;
header[1] = 0x80 | 127;
header.writeBigUInt64BE(2_000_000n, 2);
crypto.randomBytes(4).copy(header, 10);
live.socket.write(header);
let answer = Buffer.alloc(0);
live.socket.on("data", (chunk) => {
  answer = Buffer.concat([answer, chunk]);
});
await sleep(300);
ok("an oversized frame is refused", answer.includes("$error"));
live.socket.destroy();

process.exit(0);
