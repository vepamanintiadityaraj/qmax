/* QMax dashboard: polls the JSON API and renders live queue state. */
"use strict";

const POLL_MS = 1000;
const HISTORY = 60;

const state = {
  queues: [],            // latest QueueInfo list
  history: new Map(),    // name -> [{ready, delayed, inflight}]
  globalHistory: [],     // [{ready, delayed, inflight}] summed across all queues
  prevTotals: new Map(), // name -> {acked, at} for rate computation
  rates: new Map(),      // name -> acks/sec
  selected: null,
  lease: null,           // {id, token, queue}
  activity: [],          // [{kind, html, ts}] newest first
  knownQueues: null,     // Set of queue names seen on the previous poll
};

const MAX_ACTIVITY = 60;

const $ = (id) => document.getElementById(id);

/* ---------- motion helpers ---------- */

/** Smoothly tweens a number inside `el`, adding a brief "bump" pulse on change. */
function animateNumber(el, next) {
  next = Number(next);
  const hadVal = el.dataset.val !== undefined;
  const prev = Number(el.dataset.val ?? next);
  el.dataset.val = next;
  const isFloat = !Number.isInteger(next) || !Number.isInteger(prev);
  if (prev === next) {
    if (!hadVal) el.textContent = isFloat ? next.toFixed(1) : next;
    return;
  }
  const dur = 320;
  const start = performance.now();
  el.classList.remove("bump");
  void el.offsetWidth; // restart animation
  el.classList.add("bump");
  function tick(now) {
    const t = Math.min(1, (now - start) / dur);
    const eased = 1 - Math.pow(1 - t, 3);
    const v = prev + (next - prev) * eased;
    el.textContent = isFloat ? v.toFixed(1) : Math.round(v);
    if (t < 1) requestAnimationFrame(tick);
    else el.textContent = isFloat ? next.toFixed(1) : next;
  }
  requestAnimationFrame(tick);
}

/** Radial-gradient spotlight that follows the cursor over a card. */
function attachSpotlight(el) {
  if (el.dataset.spotlight) return;
  el.dataset.spotlight = "1";
  el.addEventListener("pointermove", (ev) => {
    const r = el.getBoundingClientRect();
    el.style.setProperty("--mx", `${ev.clientX - r.left}px`);
    el.style.setProperty("--my", `${ev.clientY - r.top}px`);
  });
}

/** Material-style ripple centered on the click point of a button. */
function attachRipple(el) {
  el.addEventListener("click", (ev) => {
    const r = el.getBoundingClientRect();
    const size = Math.max(r.width, r.height) * 1.4;
    const span = document.createElement("span");
    span.className = "ripple";
    span.style.width = span.style.height = `${size}px`;
    span.style.left = `${ev.clientX - r.left - size / 2}px`;
    span.style.top = `${ev.clientY - r.top - size / 2}px`;
    el.appendChild(span);
    span.addEventListener("animationend", () => span.remove());
  });
}
document.querySelectorAll(".btn").forEach(attachRipple);

/** Toast notifications for action feedback (top-right stack). */
function toast(message, kind = "") {
  const stack = $("toast-stack");
  const el = document.createElement("div");
  el.className = `toast ${kind}`.trim();
  el.innerHTML = `<span class="dot"></span><span>${escapeHtml(message)}</span>`;
  stack.appendChild(el);
  const life = setTimeout(() => dismiss(), 3200);
  el.addEventListener("click", dismiss);
  function dismiss() {
    clearTimeout(life);
    el.classList.add("leaving");
    el.addEventListener("animationend", () => el.remove(), { once: true });
  }
}

/** Sets hint text with a small entrance flourish; ok/error color the flourish. */
function setHint(el, message, kind = "") {
  el.classList.remove("show", "error", "ok-flash");
  void el.offsetWidth;
  el.textContent = message;
  if (kind) el.classList.add(kind === "error" ? "error" : "ok-flash");
  if (message) el.classList.add("show");
}

/* ---------- activity feed ---------- */

function pushActivity(kind, html) {
  state.activity.unshift({ kind, html, ts: Date.now() });
  if (state.activity.length > MAX_ACTIVITY) state.activity.length = MAX_ACTIVITY;
  renderActivity();
}

function relativeTime(ts) {
  const s = Math.max(0, Math.round((Date.now() - ts) / 1000));
  if (s < 2) return "now";
  if (s < 60) return `${s}s ago`;
  const m = Math.round(s / 60);
  if (m < 60) return `${m}m ago`;
  return `${Math.round(m / 60)}h ago`;
}

function renderActivity() {
  const feed = $("activity-feed");
  feed.innerHTML = state.activity.map((a, idx) => `
    <li class="${a.kind}" ${idx === 0 ? 'style="animation-duration: var(--dur-slow)"' : ""}>
      <span class="dot"></span>
      <span class="msg">${a.html}</span>
      <span class="when" data-ts="${a.ts}">${relativeTime(a.ts)}</span>
    </li>`).join("");
}

/** Re-stamps "Xs ago" labels without a full re-render. */
function tickActivityClock() {
  for (const el of document.querySelectorAll("#activity-feed .when")) {
    el.textContent = relativeTime(Number(el.dataset.ts));
  }
}

async function api(path, opts = {}) {
  const res = await fetch("/api" + path, {
    headers: { "Content-Type": "application/json" },
    ...opts,
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(data.error || res.statusText);
  return data;
}

/* ---------- polling ---------- */

async function poll() {
  try {
    const { queues } = await api("/queues");
    state.queues = queues;
    const now = Date.now();
    let ready = 0, delayed = 0, inflight = 0;
    const currentNames = new Set();
    for (const q of queues) {
      const name = q.config.name;
      currentNames.add(name);
      ready += q.stats.ready;
      delayed += q.stats.delayed;
      inflight += q.stats.in_flight;

      const h = state.history.get(name) || [];
      h.push({ ready: q.stats.ready, delayed: q.stats.delayed, inflight: q.stats.in_flight });
      if (h.length > HISTORY) h.shift();
      state.history.set(name, h);

      const prev = state.prevTotals.get(name);
      if (prev && now > prev.at) {
        const rate = ((q.stats.total_acked - prev.acked) * 1000) / (now - prev.at);
        state.rates.set(name, Math.max(0, rate));
      }
      state.prevTotals.set(name, { acked: q.stats.total_acked, at: now });
    }
    state.globalHistory.push({ ready, delayed, inflight });
    if (state.globalHistory.length > HISTORY) state.globalHistory.shift();

    if (state.knownQueues) {
      for (const name of currentNames) {
        if (!state.knownQueues.has(name)) {
          pushActivity("", `queue <b>${escapeHtml(name)}</b> appeared`);
        }
      }
      for (const name of state.knownQueues) {
        if (!currentNames.has(name)) {
          pushActivity("danger", `queue <b>${escapeHtml(name)}</b> disappeared`);
        }
      }
    }
    state.knownQueues = currentNames;

    renderGlobals();
    renderGrid();
    drawOverview();
    tickActivityClock();
    if (state.selected) refreshDetail();
  } catch (e) {
    /* server briefly unavailable; keep polling */
  }
  setTimeout(poll, POLL_MS);
}

/* ---------- rendering ---------- */

function renderGlobals() {
  let ready = 0, delayed = 0, inflight = 0, acked = 0;
  for (const q of state.queues) {
    ready += q.stats.ready;
    delayed += q.stats.delayed;
    inflight += q.stats.in_flight;
    acked += q.stats.total_acked;
  }
  const el = $("globals");
  if (!el.dataset.built) {
    el.dataset.built = "1";
    el.innerHTML = `
      <div class="g"><b id="g-queues">0</b><span>queues</span></div>
      <div class="g"><b id="g-ready">0</b><span>ready</span></div>
      <div class="g"><b id="g-delayed">0</b><span>delayed</span></div>
      <div class="g"><b id="g-inflight">0</b><span>in flight</span></div>
      <div class="g"><b id="g-acked">0</b><span>acked total</span></div>`;
  }
  animateNumber($("g-queues"), state.queues.length);
  animateNumber($("g-ready"), ready);
  animateNumber($("g-delayed"), delayed);
  animateNumber($("g-inflight"), inflight);
  animateNumber($("g-acked"), acked);
}

function renderGrid() {
  const grid = $("queue-grid");
  if (state.queues.length === 0) {
    grid.innerHTML = `<div class="empty">No queues yet — create one, or run <code>make demo</code>.</div>`;
    return;
  }
  const seen = new Set();
  let i = 0;
  for (const q of state.queues) {
    const name = q.config.name;
    seen.add(name);
    let card = grid.querySelector(`[data-q="${CSS.escape(name)}"]`);
    if (!card) {
      card = document.createElement("div");
      card.className = "qcard";
      card.dataset.q = name;
      card.style.setProperty("--i", i);
      card.innerHTML = `
        <div class="name"></div>
        <div class="nums">
          <div><b class="n-ready">0</b><span>ready</span></div>
          <div><b class="n-delayed">0</b><span>delayed</span></div>
          <div><b class="n-inflight">0</b><span>in flight</span></div>
          <div><b class="n-rate">0</b><span>acks/s</span></div>
        </div>
        <div class="gauge"><i></i></div>
        <canvas width="280" height="36"></canvas>
        <div class="totals"></div>`;
      card.addEventListener("click", () => selectQueue(name));
      attachSpotlight(card);
      grid.appendChild(card);
    }
    i++;
    const isDlq = name.endsWith(".dlq");
    card.querySelector(".name").innerHTML =
      `${escapeHtml(name)} <span class="badge ${q.config.ordering}">${q.config.ordering}</span>` +
      (isDlq ? ` <span class="badge dlq">dlq</span>` : "");
    animateNumber(card.querySelector(".n-ready"), q.stats.ready);
    animateNumber(card.querySelector(".n-delayed"), q.stats.delayed);
    animateNumber(card.querySelector(".n-inflight"), q.stats.in_flight);
    animateNumber(card.querySelector(".n-rate"), (state.rates.get(name) || 0).toFixed(1));
    card.querySelector(".totals").textContent =
      `enq ${q.stats.total_enqueued} · acked ${q.stats.total_acked} · nacked ${q.stats.total_nacked}` +
      ` · expired ${q.stats.total_expired} · dead ${q.stats.total_dead_lettered}`;
    card.classList.toggle("selected", state.selected === name);
    const total = q.stats.ready + q.stats.delayed + q.stats.in_flight;
    const pct = total ? Math.round((q.stats.ready / total) * 100) : 0;
    card.querySelector(".gauge i").style.width = `${pct}%`;
    drawSpark(card.querySelector("canvas"), state.history.get(name) || []);
  }
  for (const card of [...grid.querySelectorAll(".qcard")]) {
    if (!seen.has(card.dataset.q)) card.remove();
  }
}

function drawSpark(canvas, hist) {
  const ctx = canvas.getContext("2d");
  const W = canvas.width, H = canvas.height;
  ctx.clearRect(0, 0, W, H);
  if (hist.length < 2) return;
  const maxV = Math.max(1, ...hist.map((p) => p.ready + p.delayed + p.inflight));
  const series = [
    { key: (p) => p.ready + p.delayed + p.inflight, color: "#ff6b3555", fill: true },
    { key: (p) => p.ready, color: "#b4ff39", fill: false },
  ];
  for (const s of series) {
    ctx.beginPath();
    hist.forEach((p, i) => {
      const x = (i / (HISTORY - 1)) * W;
      const y = H - 2 - (s.key(p) / maxV) * (H - 6);
      i === 0 ? ctx.moveTo(x, y) : ctx.lineTo(x, y);
    });
    if (s.fill) {
      ctx.lineTo(((hist.length - 1) / (HISTORY - 1)) * W, H);
      ctx.lineTo(0, H);
      ctx.closePath();
      ctx.fillStyle = s.color;
      ctx.fill();
    } else {
      ctx.strokeStyle = s.color;
      ctx.lineWidth = 1.5;
      ctx.stroke();
    }
  }
}

function drawOverview() {
  const canvas = $("overview-chart");
  if (!canvas) return;
  const ctx = canvas.getContext("2d");
  const W = canvas.width, H = canvas.height;
  ctx.clearRect(0, 0, W, H);
  const hist = state.globalHistory;

  ctx.strokeStyle = "rgba(255,255,255,.05)";
  ctx.lineWidth = 1;
  for (let g = 1; g < 4; g++) {
    const y = (H / 4) * g;
    ctx.beginPath();
    ctx.moveTo(0, y);
    ctx.lineTo(W, y);
    ctx.stroke();
  }

  if (hist.length < 2) return;
  const maxV = Math.max(1, ...hist.map((p) => p.ready + p.delayed + p.inflight));
  const pad = 6;
  const series = [
    { key: (p) => p.ready + p.delayed + p.inflight, color: "#ff6b35", fillA: "#ff6b3533", fill: true, width: 2 },
    { key: (p) => p.ready, color: "#b4ff39", fill: false, width: 2 },
  ];
  for (const s of series) {
    ctx.beginPath();
    hist.forEach((p, i) => {
      const x = (i / (HISTORY - 1)) * W;
      const y = H - pad - (s.key(p) / maxV) * (H - pad * 2);
      i === 0 ? ctx.moveTo(x, y) : ctx.lineTo(x, y);
    });
    if (s.fill) {
      ctx.lineTo(((hist.length - 1) / (HISTORY - 1)) * W, H);
      ctx.lineTo(0, H);
      ctx.closePath();
      ctx.fillStyle = s.fillA;
      ctx.fill();
    } else {
      ctx.strokeStyle = s.color;
      ctx.lineWidth = s.width;
      ctx.lineJoin = "round";
      ctx.stroke();
    }
  }
}

/* ---------- detail panel ---------- */

function selectQueue(name) {
  state.selected = name;
  state.lease = null;
  $("leased").hidden = true;
  $("deq-result").textContent = "";
  $("enq-result").textContent = "";
  $("detail-panel").hidden = false;
  $("detail-title").textContent = name;
  renderGrid();
  refreshDetail();
  $("detail-panel").scrollIntoView({ behavior: "smooth" });
}

async function refreshDetail() {
  const name = state.selected;
  if (!name) return;
  try {
    const { messages } = await api(`/queues/${encodeURIComponent(name)}/peek?limit=10`);
    const tbody = $("peek-table").querySelector("tbody");
    tbody.innerHTML = messages.length
      ? messages.map((m) => `
          <tr>
            <td>${m.id}</td><td>${m.priority}</td><td>${m.seq}</td>
            <td>${m.delivery_count}</td>
            <td class="body-cell">${escapeHtml(JSON.stringify(m.body))}</td>
          </tr>`).join("")
      : `<tr><td colspan="5" class="empty">nothing ready</td></tr>`;
  } catch (e) {
    if (e.message.includes("not found")) closeDetail();
  }
}

function closeDetail() {
  state.selected = null;
  const panel = $("detail-panel");
  panel.style.animation = "toastOut var(--dur-fast) var(--ease-out) forwards";
  panel.addEventListener("animationend", function onEnd() {
    panel.removeEventListener("animationend", onEnd);
    panel.hidden = true;
    panel.style.animation = "";
  }, { once: true });
  renderGrid();
}

/* ---------- actions ---------- */

$("btn-close-detail").addEventListener("click", closeDetail);

$("btn-delete-queue").addEventListener("click", async () => {
  if (!confirm(`Delete queue "${state.selected}" and all of its messages?`)) return;
  const name = state.selected;
  await api(`/queues/${encodeURIComponent(name)}`, { method: "DELETE" });
  closeDetail();
  toast(`Queue "${name}" deleted`, "error");
  pushActivity("danger", `deleted queue <b>${escapeHtml(name)}</b>`);
});

$("enqueue-form").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const out = $("enq-result");
  try {
    const body = JSON.parse($("enq-body").value);
    const data = await api(`/queues/${encodeURIComponent(state.selected)}/messages`, {
      method: "POST",
      body: JSON.stringify({
        body,
        priority: Number($("enq-priority").value) || 0,
        delay_secs: Number($("enq-delay").value) || 0,
      }),
    });
    setHint(out, `enqueued as #${data.id}`, "ok");
    pushActivity("ok", `enqueued <b>#${data.id}</b> into <b>${escapeHtml(state.selected)}</b>`);
  } catch (e) {
    setHint(out, e.message, "error");
  }
});

$("btn-dequeue").addEventListener("click", async () => {
  const out = $("deq-result");
  setHint(out, "");
  try {
    const data = await api(`/queues/${encodeURIComponent(state.selected)}/dequeue`, {
      method: "POST",
      body: JSON.stringify({ max_messages: 1, wait_secs: 0 }),
    });
    if (!data.messages.length) {
      setHint(out, "queue is empty", "error");
      return;
    }
    const d = data.messages[0];
    state.lease = { id: d.message.id, token: d.lease_token, queue: state.selected };
    $("leased-body").textContent = JSON.stringify(d.message, null, 2);
    $("leased").hidden = false;
    pushActivity("", `leased <b>#${d.message.id}</b> from <b>${escapeHtml(state.selected)}</b>`);
  } catch (e) {
    setHint(out, e.message, "error");
  }
});

async function settleLease(kind) {
  if (!state.lease) return;
  const out = $("deq-result");
  try {
    await api(`/queues/${encodeURIComponent(state.lease.queue)}/${kind}`, {
      method: "POST",
      body: JSON.stringify({ id: state.lease.id, lease_token: state.lease.token }),
    });
    setHint(out, `#${state.lease.id} ${kind}ed`, kind === "ack" ? "ok" : "error");
    pushActivity(kind === "ack" ? "ok" : "warn", `${kind}ed <b>#${state.lease.id}</b> in <b>${escapeHtml(state.lease.queue)}</b>`);
    state.lease = null;
    $("leased").hidden = true;
  } catch (e) {
    setHint(out, e.message, "error");
  }
}
$("btn-ack").addEventListener("click", () => settleLease("ack"));
$("btn-nack").addEventListener("click", () => settleLease("nack"));

/* ---------- new queue dialog ---------- */

function closeDialogAnimated(dialog) {
  if (!dialog.open || dialog.classList.contains("closing")) return;
  dialog.classList.add("closing");
  const done = () => {
    dialog.classList.remove("closing");
    dialog.close();
  };
  const dur = parseFloat(getComputedStyle(document.documentElement).getPropertyValue("--dur-med")) * 1000 || 320;
  setTimeout(done, dur);
}

const newQueueDialog = $("new-queue-dialog");

$("btn-new-queue").addEventListener("click", () => {
  $("nq-error").textContent = "";
  newQueueDialog.showModal();
});

newQueueDialog.addEventListener("cancel", (ev) => {
  if (newQueueDialog.classList.contains("closing")) return;
  ev.preventDefault();
  closeDialogAnimated(newQueueDialog);
});

newQueueDialog.querySelector('button[value="cancel"]').addEventListener("click", (ev) => {
  ev.preventDefault();
  closeDialogAnimated(newQueueDialog);
});

$("new-queue-form").addEventListener("submit", async (ev) => {
  if (ev.submitter && ev.submitter.value === "cancel") return;
  ev.preventDefault();
  try {
    const name = $("nq-name").value.trim();
    await api("/queues", {
      method: "POST",
      body: JSON.stringify({
        name,
        ordering: $("nq-ordering").value,
        visibility_timeout_secs: Number($("nq-vis").value) || 30,
        max_deliveries: Number($("nq-max").value) || 0,
      }),
    });
    closeDialogAnimated(newQueueDialog);
    $("nq-name").value = "";
    toast(`Queue "${name}" created`, "success");
    pushActivity("ok", `created queue <b>${escapeHtml(name)}</b> (${$("nq-ordering").value})`);
  } catch (e) {
    $("nq-error").textContent = e.message;
  }
});

function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, (c) =>
    ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

/* ---------- footer clock ---------- */
function tickClock() {
  const el = $("foot-clock");
  if (el) el.textContent = new Date().toLocaleTimeString();
}
tickClock();
setInterval(tickClock, 1000);

poll();
