"use strict";
/* Ortak altyapı: yardımcılar, durum, sayfa yönlendirme, WebSocket, üst çubuk. */

const $ = (s, el = document) => el.querySelector(s);
const $$ = (s, el = document) => [...el.querySelectorAll(s)];
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const pad = (n, w = 2) => String(n).padStart(w, "0");
function fmtTime(ts) {
  const d = new Date(ts * 1000);
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${pad(d.getMilliseconds(), 3)}`;
}
function fmtDateTime(ts) {
  const d = new Date(ts * 1000);
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${fmtTime(ts)}`;
}
function fmtDur(s) {
  if (s == null) return "—";
  if (s < 1) return `${Math.round(s * 1000)} ms`;
  if (s < 60) return `${s.toFixed(1)} s`;
  const h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), sec = Math.floor(s % 60);
  return h ? `${h} sa ${pad(m)} dk` : `${m} dk ${pad(sec)} s`;
}
const fmtMs = (v) => (v == null ? "—" : `${v < 10 ? v.toFixed(1) : Math.round(v)} ms`);
const uid = () => Math.random().toString(36).slice(2, 10);
/** "tesis/bess/olcum#soc_yuzde" -> "bess/olcum · soc_yuzde" */
const prettyKey = (k) => { const [t, f] = String(k).split("#"); const p = t.split("/"); return p.slice(-2).join("/") + (f ? " · " + f : ""); };
const fmtBytes = (n) => (n < 1024 ? `${n} B` : n < 1048576 ? `${(n / 1024).toFixed(1)} KB` : `${(n / 1048576).toFixed(1)} MB`);
const debounce = (fn, ms) => { let t; return (...a) => { clearTimeout(t); t = setTimeout(() => fn(...a), ms); }; };

function toast(msg, kind = "") {
  const el = document.createElement("div");
  el.className = "toast " + kind;
  el.textContent = msg;
  $("#toast").appendChild(el);
  setTimeout(() => el.remove(), kind === "err" ? 6500 : 3500);
}

async function api(method, path, body, { quiet = false } = {}) {
  const opt = { method, headers: {} };
  if (body !== undefined) { opt.headers["Content-Type"] = "application/json"; opt.body = JSON.stringify(body); }
  let r;
  try { r = await fetch(path, opt); } catch (e) { if (!quiet) toast("Sunucuya ulaşılamadı", "err"); throw e; }
  let data = null;
  try { data = await r.json(); } catch { /* boş yanıt */ }
  if (!r.ok) {
    let msg = data?.detail ?? r.statusText;
    if (Array.isArray(msg)) msg = msg.map((d) => `${d.loc?.slice(-1)[0]}: ${d.msg}`).join("; ");
    if (!quiet) toast(msg, "err");
    throw new Error(msg);
  }
  return data;
}

function csvDownload(name, rows) {
  const csv = "﻿" + rows.map((r) => r.map((c) => `"${String(c ?? "").replace(/"/g, '""')}"`).join(";")).join("\r\n");
  const a = document.createElement("a");
  a.href = URL.createObjectURL(new Blob([csv], { type: "text/csv;charset=utf-8" }));
  a.download = `${name}-${new Date().toISOString().slice(0, 19).replace(/[:T]/g, "-")}.csv`;
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
}

/* ----------------------------------------------------------------- modal */
const Modal = {
  /** fields: HTML; buttons: [{label, value, cls}] ; onSubmit(formEl, value) -> false = açık kalsın */
  open({ title, body, buttons = [{ label: "Kaydet", value: "ok", cls: "primary" }], onOpen, onSubmit }) {
    const dlg = $("#modal");
    $("#modal-title").textContent = title;
    $("#modal-body").innerHTML = body;
    $("#modal-foot").innerHTML = `<button type="button" data-cancel>Vazgeç</button>` +
      buttons.map((b) => `<button value="${b.value}" class="${b.cls || ""}">${esc(b.label)}</button>`).join("");
    const form = $("#modal-form");
    $("[data-cancel]", dlg).onclick = () => dlg.close();
    form.onsubmit = async (e) => {
      const v = e.submitter?.value;
      if (v === "cancel" || !v) return;
      e.preventDefault();
      try {
        if ((await onSubmit?.(form, v)) === false) return;
      } catch (err) { if (err?.message) toast(err.message, "err"); return; }
      dlg.close();
    };
    dlg.showModal();
    onOpen?.(form);
  },
};

/* ----------------------------------------------------------------- uygulama */
const App = {
  meta: null,
  state: null,
  settings: null,
  pointNames: {},
  pages: {},
  current: null,
  listeners: {},

  on(kind, fn) { (this.listeners[kind] ||= []).push(fn); },
  emit(kind, data) { (this.listeners[kind] || []).forEach((fn) => { try { fn(data); } catch (e) { console.error(e); } }); },
  register(name, page) { this.pages[name] = page; },

  pointName(key) { return this.pointNames[key] || ""; },

  async savePointNames() {
    await api("PUT", "/api/store/point_names", { value: this.pointNames });
  },

  /* ---- yönlendirme */
  route() {
    const name = (location.hash || "#broker").slice(1);
    const page = this.pages[name] ? name : "broker";
    $$(".page").forEach((p) => p.classList.toggle("show", p.id === "page-" + page));
    $$(".sidenav a").forEach((a) => a.classList.toggle("active", a.dataset.page === page));
    this.current = page;
    this.pages[page]?.show?.();
  },

  /* ---- bağlantı */
  connectBody() {
    const s = this.settings, c = s.client;
    return { host: $("#top-host").value.trim(), port: Number($("#top-port").value), client_id: c.client_id, v: c.v, clean: c.clean, session_expiry: c.session_expiry, keepalive: c.keepalive, user: c.user, password: c.password, connect_timeout: c.connect_timeout,
      receive_maximum: c.receive_maximum, will: c.will_on ? { topic: c.will_topic, payload: c.will_payload, qos: c.will_qos, retain: c.will_retain, delay: c.will_delay } : null, health: s.health, subs: s.subs };
  },
  isActive() { const c = this.state?.client; return !!c && (c.state !== "disconnected" || c.want); },

  async toggleConnect() {
    const btn = $("#btn-connect");
    btn.disabled = true;
    try {
      if (this.isActive()) await api("POST", "/api/client/disconnect");
      else {
        await this.saveTarget();
        await api("POST", "/api/client/connect", this.connectBody());
        toast("Bağlandı", "ok");
      }
    } catch { /* toast gösterildi */ }
    btn.disabled = false;
    await this.refresh();
  },
  async saveTarget() {
    const host = $("#top-host").value.trim(), port = Number($("#top-port").value);
    if (host !== this.settings.host || port !== this.settings.port) { this.settings.host = host; this.settings.port = port; await Settings.persist(true); }
  },

  async ping() {
    const host = $("#top-host").value.trim();
    const btn = $("#btn-ping");
    btn.disabled = true; btn.textContent = "Ping…";
    try {
      const r = await api("POST", "/api/net/ping", { host, count: 4 });
      toast(r.ok ? `Ping ${host}: ${r.received}/${r.sent} yanıt, ort. ${r.avg ?? "<1"} ms` : `Ping ${host}: yanıt yok (%${r.loss} kayıp)`, r.ok ? (r.loss ? "warn" : "ok") : "err");
      this.emit("net", { kind: "ping", r });
    } catch { /* toast */ }
    btn.disabled = false; btn.textContent = "Ping";
  },

  async portTest() {
    const host = $("#top-host").value.trim(), port = Number($("#top-port").value);
    const btn = $("#btn-port");
    btn.disabled = true; btn.textContent = "Deneniyor…";
    try {
      const r = await api("POST", "/api/net/port", { host, port, timeout: 3 });
      toast(r.open ? `${host}:${port} açık (${r.ms} ms)` : `${host}:${port} kapalı — ${r.error}`, r.open ? "ok" : "err");
      this.emit("net", { kind: "port", r });
    } catch { /* toast */ }
    btn.disabled = false; btn.textContent = "Port testi";
  },

  /* ---- durum */
  async refresh() {
    let st;
    try { st = await api("GET", "/api/state", undefined, { quiet: true }); } catch { return; }
    this.state = st;
    this.renderTop(st);
    this.emit("state", st);
  },

  renderTop(st) {
    const m = st.client, h = m.health, on = m.state === "ready", re = m.state === "disconnected" && m.want;
    const lv = $("#linkviz");
    lv.dataset.state = re ? "reconnect" : m.state;
    $("#lv-state").textContent = re ? "Bağlantı koptu" : { disconnected: "Bağlı değil", connecting: "Bağlanıyor…", ready: "Bağlı" }[m.state];
    $("#lv-ip").textContent = on || re ? `${m.config.host} : ${m.config.port}` : `${$("#top-host").value} : ${$("#top-port").value}`;
    $("#lv-sub").textContent = re ? (h.reconnect_in != null ? `Yeniden deneme ${Math.ceil(h.reconnect_in)} s (#${h.attempt + 1})` : m.reason) : on ? `${m.cid} · MQTT ${m.config.v === 5 ? "5.0" : "3.1.1"} · ${fmtDur(h.uptime)}` : m.reason;
    lv.title = m.reason || "";
    const active = this.isActive(), btn = $("#btn-connect");
    btn.textContent = active ? (re ? "Durdur" : "Bağlantıyı kes") : "Bağlan";
    btn.classList.toggle("stop", active);
    $("#top-host").disabled = $("#top-port").disabled = active;
    const lvl = { ok: ["İyi", "ok"], warn: ["Uyarı", "warn"], bad: ["Kötü", "bad"], off: ["—", ""] }[h.level], ph = $("#pill-health");
    ph.textContent = `Sağlık: ${lvl[0]}`; ph.className = "pill " + lvl[1]; ph.title = h.issues.join("\n") || "Sorun yok";
    const b = st.broker, pb = $("#pill-broker"), n = b.sessions.filter((x) => x.on).length;
    pb.textContent = b.running ? `Broker :${b.port} · ${n} istemci` : "Broker: kapalı"; pb.className = "pill " + (b.running ? "ok" : "");
    const dv = st.sim.devices, k = dv.filter((x) => x.state === "on").length, ps = $("#pill-sim");
    ps.textContent = st.sim.active ? `Saha: ${k}/${dv.length}` : "Saha: kapalı"; ps.className = "pill " + (st.sim.active ? (k ? "ok" : "warn") : "");
  },

  /* ---- paket animasyonu */
  _pkts: 0,
  packet(ev) {
    if (ev.source !== "client" || this._pkts > 6 || document.hidden) return;
    const w = $("#wire");
    const el = document.createElement("i");
    el.className = `pkt ${ev.dir}${ev.type === "PUBLISH" ? "" : " small"}`;
    this._pkts++;
    el.addEventListener("animationend", () => { el.remove(); this._pkts--; });
    w.appendChild(el);
  },

  /* ---- WebSocket */
  connectWs() {
    const ws = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws`);
    ws.onopen = () => { $("#ws-dot").className = "dot ok"; $("#ws-dot").title = "Arayüz bağlantısı: bağlı"; };
    ws.onclose = () => { $("#ws-dot").className = "dot"; $("#ws-dot").title = "Arayüz bağlantısı koptu"; setTimeout(() => this.connectWs(), 1500); };
    ws.onmessage = (m) => {
      const msg = JSON.parse(m.data);
      if (msg.kind === "history") { this.emit("history", msg.events); return; }
      const frames = [];
      let stateChanged = false;
      for (const ev of msg.events) {
        if (ev.kind === "frame" || ev.kind === "log") { frames.push(ev); if (ev.kind === "frame") this.packet(ev); }
        else if (ev.kind === "state") stateChanged = true;
        else this.emit(ev.kind, ev);
      }
      if (frames.length) this.emit("frames", frames);
      if (stateChanged) this.refresh();
    };
  },

  setTheme(t) {
    document.documentElement.dataset.theme = t;
    localStorage.setItem("theme", t);
    this.emit("theme", t);
  },

  async start() {
    this.meta = await api("GET", "/api/meta");
    $("#ver").textContent = `v${this.meta.version}`;
    const names = await api("GET", "/api/store/point_names");
    this.pointNames = names.value || {};
    await Settings.load();
    $("#conn-form").addEventListener("submit", (e) => { e.preventDefault(); this.toggleConnect(); });
    $("#btn-ping").addEventListener("click", () => this.ping());
    $("#btn-port").addEventListener("click", () => this.portTest());
    $("#btn-theme").addEventListener("click", () => {
      const t = document.documentElement.dataset.theme === "dark" ? "light" : "dark";
      this.setTheme(t);
      if (this.settings) { this.settings.theme = t; Settings.persist(true); }
    });
    for (const p of Object.values(this.pages)) await p.init?.();
    window.addEventListener("hashchange", () => this.route());
    this.route();
    await this.refresh();
    this.connectWs();
    setInterval(() => this.refresh(), 1000);
  },
};
