"use strict";
/* Konular: konu ağacı, abonelikler ve dashboard'un kullandığı noktalar (konu ya da konu#alan). */

const Points = {
  topics: new Map(), map: new Map(), open: new Set(), sel: null, dirty: false,
  order: (a, b) => a.key.localeCompare(b.key, "tr"),

  /** Cihazın "durum" konusu offline ise o cihazın bütün değerleri bayattır */
  device(topic) { const p = topic.split("/"); for (let i = p.length; i > 0; i--) { const d = this.topics.get(p.slice(0, i).join("/") + "/durum"); if (d) return d; } return null; },
  dead(p) { if (App.state && App.state.client.state !== "ready") return true; const d = p.topic.endsWith("/durum") ? null : this.device(p.topic); return d?.value === "offline"; },
  quality(p) { return App.state && App.state.client.state !== "ready" ? "BAĞLI DEĞİL" : this.dead(p) ? "CİHAZ KOPUK" : ""; },

  flat(o, pre = "", out = [], depth = 0) {
    for (const [k, v] of Object.entries(o)) {
      if (out.length >= 200) break;
      const path = pre ? pre + "." + k : k;
      if (v && typeof v === "object" && depth < 4) this.flat(v, path, out, depth + 1); else out.push([path, v]);
    }
    return out;
  },
  parse(r) {
    const base = { topic: r.topic, ts: r.ts }, pts = [];
    let j = null;
    if (/^\s*[[{]/.test(r.value)) { try { j = JSON.parse(r.value); } catch { /* düz metin */ } }
    if (j && typeof j === "object") for (const [f, v] of this.flat(j)) pts.push({ ...base, key: `${r.topic}#${f}`, field: f, raw: v, v: v === null ? "null" : typeof v === "object" ? JSON.stringify(v) : String(v) });
    else pts.push({ ...base, key: r.topic, field: "", raw: r.value, v: r.value });
    return pts;
  },
  put(rows) {
    const pts = [];
    for (const r of rows) { this.topics.set(r.topic, r); for (const p of this.parse(r)) { this.map.set(p.key, p); pts.push(p); } }
    App.emit("points", pts);
    this.schedule();
  },
  async load() {
    this.topics.clear(); this.map.clear();
    this.put(await api("GET", "/api/client/topics", undefined, { quiet: true }));
    App.emit("topics_reset");
  },
  schedule: debounce(() => { if (App.current === "konular") Points.render(); }, 120),

  tree() {
    const q = $("#tp-search").value.trim().toLowerCase(), root = { kids: new Map(), n: 0 };
    for (const r of this.topics.values()) {
      if (q && !`${r.topic} ${App.pointName(r.topic)} ${r.value}`.toLowerCase().includes(q)) continue;
      let n = root; n.n++;
      for (const s of r.topic.split("/")) { if (!n.kids.has(s)) n.kids.set(s, { kids: new Map(), n: 0 }); n = n.kids.get(s); n.n++; }
      n.r = r;
    }
    return [root, !!q];
  },
  node(name, n, path, d, all) {
    const open = all || this.open.has(path), kids = n.kids.size, r = n.r, now = Date.now() / 1000;
    return `<button type="button" data-p="${esc(path)}" class="${path === this.sel ? "on" : ""}${r && now - r.ts < 1 ? " fresh" : ""}" style="padding-left:${8 + d * 16}px"><span class="car">${kids ? (open ? "▾" : "▸") : "·"}</span><b>${esc(name) || "<i>(boş)</i>"}</b>` +
      (r ? `<span class="tv${r.value === "offline" ? " vBAD" : ""}">${esc(r.value.slice(0, 90))}</span>${r.retain ? '<span class="tag info" title="Saklanan mesaj olarak geldi">R</span>' : ""}` : "") + `<span class="c">${kids ? n.n + " konu" : r ? "×" + r.n : ""}</span></button>` +
      (kids && open ? [...n.kids].sort((a, b) => a[0].localeCompare(b[0], "tr")).map(([k, x]) => this.node(k, x, path + "/" + k, d + 1, all)).join("") : "");
  },
  render() {
    const [root, all] = this.tree();
    setHtml($("#tp-tree"), [...root.kids].sort((a, b) => a[0].localeCompare(b[0], "tr")).map(([k, x]) => this.node(k, x, k, 0, all)).join("") || `<p class="empty">Henüz mesaj gelmedi. Bir broker'a bağlanın ve abone olun.</p>`);
    $("#tp-count").textContent = root.n;
    this.detail();
  },
  detail() {
    const r = this.topics.get(this.sel), el = $("#tp-detail");
    if (!r) { setHtml(el, `<h2>Konu ayrıntısı</h2><p class="muted">Soldan bir konu seçin. JSON gelen konularda her alan ayrı bir nokta olur ve dashboard'a eklenebilir.</p>`); return; }
    const pts = this.parse(r), kv = (k, v) => (v === "" || v == null ? "" : `<span>${k}</span><div>${v}</div>`);
    const q = this.quality(r);
    setHtml(el, `<h2 class="mono">${esc(r.topic)}</h2>${q ? `<p><span class="tag bad">${q}</span></p>` : ""}<div class="kv">${kv("Son geliş", fmtDateTime(r.ts))}${kv("Mesaj sayısı", r.n)}${kv("Boyut", fmtBytes(r.size))}${kv("QoS", r.qos)}${kv("Bayrak", [r.retain && "RETAIN (saklanan)", r.dup && "DUP (tekrar)"].filter(Boolean).join(", "))}${kv("Özellikler", esc(r.props))}</div>` +
      `<table class="data" style="margin:12px 0"><thead><tr><th>${pts[0]?.field ? "Alan" : "Değer"}</th><th>Ad</th><th></th><th></th></tr></thead><tbody>${pts.map((p) => `<tr data-key="${esc(p.key)}"><td class="ref">${esc(p.field || "—")}</td><td>${esc(App.pointName(p.key)) || '<span class="muted">—</span>'}</td><td class="val" title="${esc(p.v)}">${esc(p.v.slice(0, 60))}</td><td><button type="button" class="small" data-a="dash" title="Dashboard'a ekle">▦</button> <button type="button" class="small" data-a="name" title="Ad ver">✎</button></td></tr>`).join("")}</tbody></table>` +
      `<details open><summary>Ham yük</summary><pre class="netout">${esc(r.value)}</pre></details><div class="row wrap" style="margin-top:10px"><button type="button" data-a="pub">Bu konuya yayınla</button><button type="button" data-a="log">Kayıtta ara</button><button type="button" class="danger" data-a="unretain" title="Boş ve saklanan mesaj gönderir; broker sakladığı mesajı siler">Saklanan mesajı sil</button></div>`);
  },
  rename(key) {
    Modal.open({
      title: "Ad ver", body: `<div class="grid"><label><span class="mono">${esc(key)}</span><input name="nm" maxlength="80" value="${esc(App.pointName(key))}" placeholder="ör. Batarya doluluğu"><small>Yalnız bu programda görünür</small></label></div>`,
      onOpen: (f) => f.elements.nm.focus(),
      onSubmit: async (f) => { const v = f.elements.nm.value.trim(); if (v) App.pointNames[key] = v; else delete App.pointNames[key]; await App.savePointNames(); App.emit("names"); this.render(); },
    });
  },
  renderSubs(st) {
    const live = st.client.state === "ready", l = live || st.client.want ? st.client.subs : App.settings.subs.map((s) => ({ ...s, granted: null }));
    setHtml($("#sb-list"), l.map((s) => {
      const bad = s.granted >= 0x80, opt = [s.no_local && "kendi yayınım gelmez", s.rap && "saklama bayrağı korunur", s.rh === 1 && "saklananlar yalnız yeni abonelikte", s.rh === 2 && "saklananlar gelmez"].filter(Boolean).join(", ");
      return `<span class="pill ${bad ? "bad" : s.granted == null ? "" : "ok"}" title="${bad ? "Broker reddetti" : s.granted == null ? "Bağlanınca abone olunacak" : `Broker QoS ${s.granted} verdi`}${opt ? " · " + opt : ""}">${esc(s.filter)} · istenen Q${s.qos}${s.granted == null || bad ? (bad ? " · reddedildi" : "") : ` · verilen Q${s.granted}`} <button type="button" class="icon small" data-x="${esc(s.filter)}" title="Abonelikten çık">✕</button></span>`;
    }).join("") || `<span class="muted">Abonelik yok; hiçbir mesaj gelmez.</span>`);
  },
};

App.register("konular", {
  async init() {
    const P = Points;
    for (const p of ["tesis", "tesis/ges", "tesis/bess", "tesis/sebeke"]) P.open.add(p);
    $("#tp-search").addEventListener("input", debounce(() => P.render(), 150));
    $("#tp-open").addEventListener("click", () => { for (const t of P.topics.keys()) { const s = t.split("/"); for (let i = 1; i < s.length; i++) P.open.add(s.slice(0, i).join("/")); } P.render(); });
    $("#tp-close").addEventListener("click", () => { P.open.clear(); P.render(); });
    $("#tp-clear").addEventListener("click", () => api("POST", "/api/client/topics/clear"));
    $("#tp-export").addEventListener("click", () => csvDownload("mqtt-konular", [["konu", "alan", "ad", "deger", "qos", "retain", "adet", "son_gelis"], ...[...P.topics.values()].sort((a, b) => a.topic.localeCompare(b.topic)).flatMap((r) => P.parse(r).map((p) => [r.topic, p.field, App.pointName(p.key), p.v, r.qos, r.retain ? 1 : 0, r.n, fmtDateTime(r.ts)]))]));
    $("#tp-tree").addEventListener("click", (e) => { const p = e.target.closest("[data-p]")?.dataset.p; if (p == null) return; if (!P.topics.has(p) || p === P.sel || e.target.closest(".car")) { if (!P.open.delete(p)) P.open.add(p); } P.sel = p; P.render(); });
    $("#tp-detail").addEventListener("click", async (e) => {
      const a = e.target.closest("[data-a]")?.dataset.a, key = e.target.closest("tr[data-key]")?.dataset.key;
      if (a === "dash") Dashboard.quickAdd(P.map.get(key));
      else if (a === "name") P.rename(key);
      else if (a === "pub") { Publisher.fill({ topic: P.sel }); location.hash = "#yayin"; }
      else if (a === "log") { $("#fr-search").value = P.sel; $("#fr-search").dispatchEvent(new Event("input")); location.hash = "#kayit"; }
      else if (a === "unretain" && confirm(`${P.sel} konusunda saklanan mesaj silinsin mi?`)) { try { await api("POST", "/api/client/publish", { topic: P.sel, payload: "", retain: true, qos: 1, label: "Saklananı sil" }); toast("Boş mesaj gönderildi; broker saklananı sildi", "ok"); } catch { /* toast */ } }
    });
    $("#sb-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const x = e.target.elements, s = { filter: x.filter.value.trim(), qos: Number(x.qos.value), no_local: x.no_local.checked, rap: x.rap.checked, rh: Number(x.rh.value) };
      try { await api("POST", "/api/client/subscribe", s); } catch { return; }
      App.settings.subs = [...App.settings.subs.filter((k) => k.filter !== s.filter), s];
      await Settings.persist(true); x.filter.value = ""; App.refresh();
    });
    $("#sb-list").addEventListener("click", async (e) => {
      const f = e.target.dataset.x;
      if (f == null) return;
      if (App.state.client.subs.some((s) => s.filter === f)) { try { await api("POST", "/api/client/unsubscribe", { topic: f }); } catch { return; } }
      App.settings.subs = App.settings.subs.filter((k) => k.filter !== f);
      await Settings.persist(true); App.refresh();
    });
    App.on("topics", (ev) => P.put(ev.rows));
    App.on("topics_cleared", () => { P.sel = null; P.load().then(() => P.render()); });
    App.on("state", (st) => { if (App.current === "konular") { P.renderSubs(st); P.detail(); } });
    App.on("history", () => P.load().catch(() => {}));
  },
  show() { Points.render(); if (App.state) Points.renderSubs(App.state); },
});
