import { RestlessClient } from "/vendor/restless/client.js";
import { encryptNote, decryptNote } from "/src/crypto.mjs";
const $ = (s) => document.querySelector(s);
let frames = 0, bytesIn = 0, bytesOut = 0, board = null;

// Payload inspector: wrap the socket, log every frame's type/seq/bytes.
class InspectingWS extends WebSocket {
  constructor(url) { super(url);
    this.addEventListener("message", (e) => logFrame("in", e.data)); }
  send(data) { logFrame("out", data); super.send(data); }
}
function logFrame(dir, data, bytesOverride) {
  const bytes = bytesOverride ?? new TextEncoder().encode(String(data)).length;
  frames++; dir === "in" ? bytesIn += bytes : bytesOut += bytes;
  let type = "?", seq = "";
  try { const f = JSON.parse(data); type = f.type || "?"; seq = f.seq ?? f.rev ?? ""; } catch {}
  const tr = document.createElement("tr");
  tr.innerHTML = `<td>${dir === "in" ? "←" : "→"}</td><td>${type}</td><td>${seq}</td><td>${bytes} B</td>`;
  const tb = $("#frames"); tb.prepend(tr); while (tb.rows.length > 14) tb.lastChild.remove();
  $("#totals").textContent = `frames ${frames} · in ${bytesIn} B · out ${bytesOut} B`;
}

let client;
function connect() {
  client?.close();
  const roomName = $("#room").value || "lobby";
  client = new RestlessClient(`ws://${location.host}/restless`, {
    token: $("#name").value || "anon", WebSocketImpl: InspectingWS,
    // CDN-native cold load (issue #4): the public lobby boots from the
    // Edge snapshot (cacheable, br/gzip, ETag-revalidated) and the
    // socket only diff-catch-ups by seq. Other rooms are not public,
    // so they keep the plain socket snapshot.
    edgeBoot: roomName === "lobby" ? {
      snapshotUrl: "/edge/latest/{query}?args={args}",
      fetchImpl: async (url, opts) => {
        const res = await fetch(url, opts);
        // Inspector row with the real (decoded) snapshot size; wire
        // bytes are smaller under br/gzip — see bench/cdn.mjs.
        res.clone().text().then((text) => logFrame("in",
          JSON.stringify({ type: "edge-boot", seq: res.headers.get("etag") || "" }),
          new TextEncoder().encode(text).length)).catch(() => {});
        return res;
      },
      onBootError: (e) => logFrame("in", JSON.stringify({ type: "edge-boot-error", message: String(e.message || e) })),
    } : false,
    storage: localStorage, storageKey: "pulseboard.outbox",
    onStatus: (s) => { const el = $("#status");
      el.textContent = s; el.className = "pill " + (s === "connected" ? "on" : "off"); },
  });
  client.live("board", { room: $("#room").value || "lobby" }, (data) => { board = data; render(); });
  client.connect().then(() => client.call("presence.join", { room: $("#room").value }).catch(() => {}));
}
setInterval(() => { if (client) $("#queue").textContent = `offline queue: ${client.outboxSize}`; }, 400);

function render() {
  if (!board) return;
  $("#cols").innerHTML = ["todo", "doing", "done"].map((col) => `
    <div class="col"><h4>${col}</h4>${board.tasks.filter((t) => t.column === col).map((t) => `
      <div class="card">${escapeHtml(t.title)}<small>${escapeHtml(t.assignee || "unassigned")}</small>
      ${["todo", "doing", "done"].filter((c) => c !== col).map((c) =>
        `<button data-move="${t.id}:${c}">→ ${c}</button>`).join("")}
      <button data-assign="${t.id}">assign me</button></div>`).join("")}</div>`).join("");
  $("#activity").innerHTML = board.activity.slice(0, 8).map((a) => `<li>${escapeHtml(a.text)}</li>`).join("");
  $("#notes").innerHTML = board.notes.map((n) =>
    `<li>🔒 ${escapeHtml(n.author)} · ciphertext ${n.envelope.ct.length} chars <span data-note="${n.id}"></span></li>`).join("");
  document.querySelectorAll("[data-move]").forEach((b) => b.onclick = () => {
    const [id, column] = b.dataset.move.split(":"); client.call("task.move", { room: room(), id, column }); });
  document.querySelectorAll("[data-assign]").forEach((b) => b.onclick = () =>
    client.call("task.assign", { room: room(), id: b.dataset.assign, assignee: $("#name").value }));
}
const room = () => $("#room").value || "lobby";
const escapeHtml = (s) => String(s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

$("#add").onsubmit = (e) => { e.preventDefault();
  client.call("task.create", { room: room(), title: $("#title").value, assignee: $("#assignee").value });
  $("#title").value = ""; };
$("#note").onsubmit = async (e) => { e.preventDefault(); $("#noteerr").textContent = "";
  try { const envelope = await encryptNote($("#pass").value, $("#notetext").value);
    await client.call("note.add", { room: room(), envelope }); $("#notetext").value = "";
  } catch (err) { $("#noteerr").textContent = err.message; } };
$("#decrypt").onclick = async () => { $("#noteerr").textContent = "";
  for (const n of board?.notes ?? []) {
    const slot = document.querySelector(`[data-note="${n.id}"]`);
    try { slot.textContent = "→ " + await decryptNote($("#pass").value, n.envelope); }
    catch { slot.textContent = "→ ✗ wrong passphrase / tampered"; $("#noteerr").textContent = "Decryption failed: wrong passphrase or tampered ciphertext (GCM tag)."; }
  } };
let killed = false;
$("#kill").onclick = () => { killed = !killed;
  $("#kill").textContent = killed ? "Heal connection" : "Kill connection";
  killed ? client.disconnect() : client.connect(); };
$("#name").onchange = $("#room").onchange = connect;
connect();
