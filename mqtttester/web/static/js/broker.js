"use strict";
/* Broker sayfası ve "Kim ne aldı?" sayfası. */

const ST = { "teslim": "ok", "gönderildi": "ok", "onay bekliyor": "warn", "tamamlanıyor": "warn", "kuyrukta": "warn", "atıldı": "bad", "kayboldu": "bad", "reddedildi": "bad", "silindi": "bad" };
const qosTag = (q) => `<span class="tag" title="QoS ${q}">Q${q}</span>`;

const BrokerPage = {
  was: null, ret: [],

  render(st) {
    const b = st.broker, n = b.n, f = $("#br-form");
    if (this.was !== b.running) {
      this.was = b.running;
      for (const el of f.elements) { if (!el.name) continue; if (el.type === "checkbox") el.checked = b.config[el.name]; else el.value = el.name === "port" && b.running ? b.port : b.config[el.name]; el.disabled = b.running; }
      $("#br-start").disabled = b.running; $("#br-stop").disabled = $("#br-connect").disabled = !b.running;
      this.loadRetained();
    }
    const s = $("#br-state");
    s.textContent = b.running ? `Çalışıyor · ${b.host}:${b.port}` : "Kapalı"; s.className = "pill " + (b.running ? "ok" : "");
    setHtml($("#br-metrics"), metric("Çalışma süresi", b.running ? fmtDur(b.uptime) : "—") + metric("Alınan yayın", n.pub_in) + metric("Dağıtılan yayın", n.pub_out) +
      metric("Yayınlanan vasiyet", n.wills) + metric("Atılan mesaj", n.dropped, n.dropped ? "warn" : "") + metric("Reddedilen bağlantı", n.refused, n.refused ? "warn" : ""));
    /* oturumlar */
    const on = b.sessions.filter((x) => x.on).length;
    $("#se-count").textContent = `${on} bağlı${b.sessions.length > on ? ` · ${b.sessions.length - on} çevrimdışı, oturumu saklanıyor` : ""}`;
    setHtml($("#se-list"), b.sessions.map((x) => this.card(x)).join("") || `<p class="muted">Henüz bağlanan yok. <b>Demoyu başlat</b> altı saha cihazını ve bu programın istemcisini bağlar.</p>`);
    $("#dl-cids").innerHTML = `<option value="*">` + b.sessions.map((x) => `<option value="${esc(x.cid)}">`).join("");
    /* kullanıcılar */
    $("#us-note").textContent = b.config.allow_anonymous ? "Parolasız giriş açık" : "Yalnız bu kullanıcılar girebilir";
    setHtml($("#us-list"), b.users.map((u) => `<span class="pill">${esc(u)} <button type="button" class="icon small" data-u="${esc(u)}" title="Sil">✕</button></span>`).join("") || `<span class="muted">Kullanıcı yok</span>`);
    /* hatalar */
    setHtml($("#ft-list"), b.faults.map((x) => `<div class="conn-row"><b>${esc(App.meta.faults[x.kind][0])}</b><span>İstemci <b>${esc(x.client)}</b></span><span>${x.count ? `kalan <b>${Math.max(0, x.count - x.hits)}</b>` : "sürekli"}</span>${x.kind === "delay_ack" ? `<span><b>${x.delay}</b> s</span>` : ""}<span>oldu: <b>${x.hits}</b></span><span class="grow"></span><button type="button" class="small" data-f="${esc(x.id)}">Kaldır</button></div>`).join(""));
  },

  card(x) {
    const nums = x.on
      ? [["Gelen", x.rx], ["Giden", x.tx], ["Kuyruk", x.queue], ["Onaysız", x.inflight], ["Son ses", fmtDur(x.idle)], ["Canlı tutma", x.keepalive ? `${x.keepalive} s` : "kapalı"]]
      : [["Kuyruk", x.queue], ["Onaysız", x.inflight], ["Atılan", x.dropped], ["Ayrılalı", fmtDur(x.left)], ["Ömür", x.expiry >= 0xFFFFFFFF ? "süresiz" : fmtDur(x.expiry)]];
    return `<div class="stream${x.on ? "" : " off"}"><h3>${esc(x.cid)} <span class="tag ${x.on ? "ok" : ""}">${x.on ? "bağlı" : "çevrimdışı"}</span><span class="tag">MQTT ${esc(x.v)}</span>${x.user ? `<span class="tag info">${esc(x.user)}</span>` : ""}</h3>` +
      `<div class="meta">${x.on ? `${esc(x.peer)} · ${fmtDur(x.since)}` : esc(x.why)}${x.dropped ? ` · <b class="vBAD">${x.dropped} mesaj atıldı</b>` : ""}</div>` +
      `<div class="nums">${nums.map(([a, v]) => `<div><span>${a}</span><b>${v}</b></div>`).join("")}</div>` +
      `<div class="chips">${x.subs.map((s) => `<span class="pill" title="Abonelik">▤ ${esc(s.filter)} ${qosTag(s.qos)}</span>`).join("") || `<span class="muted">Abonelik yok, yalnız yayınlıyor</span>`}</div>` +
      (x.will ? `<div class="meta" title="Bu istemci aniden kaybolursa yayınlanacak">✉ Son vasiyet: <b>${esc(x.will.topic)}</b> = ${esc(x.will.value)}${x.will.delay ? `, ${x.will.delay} s gecikmeli` : ""}</div>` : "") +
      `<div class="row wrap" style="margin-top:8px">${x.on ? `<button type="button" class="small" data-k="cut" data-c="${esc(x.cid)}" title="Bağlantıyı aniden keser; vasiyet yayınlanır">Kabloyu çek</button><button type="button" class="small" data-k="disconnect" data-c="${esc(x.cid)}" title="Broker bağlantıyı kapatır">Bağlantıyı kapat</button>` : ""}<button type="button" class="small danger" data-k="delete" data-c="${esc(x.cid)}" title="Abonelikleri ve bekleyen mesajları da siler">Oturumu sil</button></div></div>`;
  },

  async loadRetained() { try { this.ret = await api("GET", "/api/broker/retained", undefined, { quiet: true }); } catch { return; } this.renderRetained(); },
  renderRetained() {
    const sys = $("#rt-sys").checked, l = this.ret.filter((r) => sys || !r.topic.startsWith("$"));
    setHtml($("#rt-table tbody"), l.map((r) => `<tr><td class="ref">${esc(r.topic)}</td><td class="val" title="${esc(r.value)}">${esc(r.value.slice(0, 120))}</td><td class="num">${r.qos}</td><td>${esc(r.from)}</td><td class="mono">${fmtDateTime(r.ts)}</td><td class="num">${r.left == null ? "süresiz" : r.left + " s"}</td><td><button type="button" class="small" data-t="${esc(r.topic)}">Sil</button></td></tr>`).join("") ||
      `<tr><td colspan="7" class="muted" style="text-align:center;padding:14px">Saklanan mesaj yok. RETAIN bayrağıyla yayınlanan son mesaj burada durur.</td></tr>`);
  },

  async start() {
    const f = $("#br-form"), b = {};
    if (!f.reportValidity()) return false;
    for (const el of f.elements) if (el.name) b[el.name] = el.type === "checkbox" ? el.checked : el.type === "number" ? Number(el.value) : el.value;
    if (b.host === "0.0.0.0" && b.allow_anonymous && !confirm("Broker parolasız olarak tüm ağa açılacak. Ağdaki herkes okuyup yazabilir. Devam edilsin mi?")) return false;
    try { await api("POST", "/api/broker/start", b); } catch { return false; }
    await App.refresh();
    return true;
  },
  async connectHere() {
    if (App.isActive()) await api("POST", "/api/client/disconnect");
    await App.refresh();
    $("#top-host").value = "127.0.0.1"; $("#top-port").value = App.state.broker.port;
    await App.toggleConnect();
  },
  async demo(btn) {
    btn.disabled = true;
    try {
      if (!App.state.broker.running && !(await this.start())) return;
      const b = App.state.broker, t = App.state.sim.target;
      if (!App.state.sim.active) {
        if (t.host !== "127.0.0.1" || t.port !== b.port) await api("POST", "/api/sim/target", { host: "127.0.0.1", port: b.port, day: App.state.sim.day });
      }
      await api("POST", "/api/sim/action", { id: "*", act: "start" });
      const c = App.state.client;
      if (!(c.state === "ready" && c.config.port === b.port)) await this.connectHere();
      toast("Demo çalışıyor: saha cihazları yayınlıyor, istemci dinliyor", "ok");
    } catch { /* toast */ } finally { btn.disabled = false; }
  },
};

App.register("broker", {
  init() {
    const B = BrokerPage, ft = $("#ft-form"), post = (p, b) => api("POST", "/api/broker/" + p, b).then(() => App.refresh()).catch(() => {});
    ft.elements.kind.innerHTML = Object.entries(App.meta.faults).map(([k, v]) => `<option value="${k}">${esc(v[0])}</option>`).join("");
    const hint = () => { const k = ft.elements.kind.value; $("#ft-hint").textContent = App.meta.faults[k][1]; $("#ft-delay").classList.toggle("hidden", k !== "delay_ack"); };
    ft.elements.kind.addEventListener("change", hint); hint();
    $("#br-form").addEventListener("submit", (e) => { e.preventDefault(); B.start(); });
    $("#br-stop").addEventListener("click", () => post("stop"));
    $("#br-connect").addEventListener("click", () => B.connectHere().catch(() => {}));
    $("#br-demo").addEventListener("click", (e) => B.demo(e.target));
    ft.addEventListener("submit", (e) => { e.preventDefault(); const x = ft.elements; post("fault", { kind: x.kind.value, client: x.client.value.trim() || "*", count: Number(x.count.value), delay: Number(x.delay.value) }); });
    $("#ft-list").addEventListener("click", (e) => { const id = e.target.dataset.f; if (id) post("fault/delete", { id }); });
    $("#us-form").addEventListener("submit", (e) => { e.preventDefault(); const x = e.target.elements; post("user", { name: x.name.value, password: x.password.value }).then(() => e.target.reset()); });
    $("#us-list").addEventListener("click", (e) => { const u = e.target.dataset.u; if (u && confirm(`"${u}" kullanıcısı silinsin mi?`)) post("user/delete", { name: u }); });
    $("#se-list").addEventListener("click", (e) => { const d = e.target.dataset; if (d.k && (d.k !== "delete" || confirm(`"${d.c}" oturumu, abonelikleri ve bekleyen mesajlarıyla silinsin mi?`))) post("kick", { cid: d.c, mode: d.k }); });
    $("#rt-sys").addEventListener("change", () => B.renderRetained());
    $("#rt-clear").addEventListener("click", () => { if (confirm("Saklanan bütün mesajlar silinsin mi?")) post("retained/clear", {}).then(() => B.loadRetained()); });
    $("#rt-table").addEventListener("click", (e) => { const t = e.target.dataset.t; if (t) post("retained/clear", { topic: t }).then(() => B.loadRetained()); });
    let k = 0;
    App.on("state", (st) => { if (App.current !== "broker") return; B.render(st); if (++k % 2 === 0) B.loadRetained(); });
  },
  show() { if (App.state) BrokerPage.render(App.state); BrokerPage.loadRetained(); },
});

/* ------------------------------------------------------------- Kim ne aldı? */
const Deliv = {
  map: new Map(), MAX: 1000, sel: null, paused: false,
  match(r) {
    const f = $("#dl-filter").value, q = $("#dl-search").value.trim().toLowerCase();
    if (r.topic.startsWith("$") && !q) return false;
    if (f === "bad" && !r.to.some((x) => ST[x.st] !== "ok")) return false;
    if (f === "none" && r.to.length) return false;
    if (f === "will" && !r.will) return false;
    return !q || `${r.from} ${r.topic} ${r.value} ${r.to.map((x) => x.cid + " " + x.st).join(" ")}`.toLowerCase().includes(q);
  },
  chip(x) { return `<span class="tag ${ST[x.st] || ""}" title="${esc(x.st)}${x.note ? " · " + esc(x.note) : ""}">${esc(x.cid)} · ${esc(x.st)}${x.ms != null ? ` ${fmtMs(x.ms)}` : ""}${x.note ? ` (${esc(x.note)})` : ""}</span>`; },
  render() {
    const l = [...this.map.values()].filter((r) => this.match(r)).slice(-300).reverse();
    setHtml($("#dl-table tbody"), l.map((r) => `<tr class="click${r.id === this.sel ? " sel" : ""}" data-id="${r.id}"><td class="num">${r.id}</td><td class="mono">${fmtTime(r.ts)}</td><td>${esc(r.from)}${r.will ? ' <span class="tag warn">vasiyet</span>' : ""}</td><td class="ref">${esc(r.topic)}</td><td class="val" title="${esc(r.value)}">${esc(r.value.slice(0, 70))}</td><td class="num">${r.qos}${r.retain ? ' <span class="tag info">RETAIN</span>' : ""}</td><td class="wrap">${r.to.slice(0, 12).map((x) => this.chip(x)).join(" ") || '<span class="muted">abone yok</span>'}${r.to.length > 12 ? ` +${r.to.length - 12}` : ""}</td></tr>`).join(""));
    $("#dl-empty").classList.toggle("hidden", this.map.size > 0);
    this.viz(this.map.get(this.sel) || l[0]);
  },
  viz(r) {
    if (!r) { setHtml($("#dl-viz"), `<p class="muted">Bir mesaj seçince yolculuğu burada çizilir.</p>`); return; }
    const to = r.to.slice(0, 6), H = Math.max(150, to.length * 34 + 20), cy = H / 2, col = { ok: "var(--good)", warn: "var(--warn)", bad: "var(--bad)" }, cut = (s, n) => (s.length > n ? s.slice(0, n - 1) + "…" : s);
    const box = (x, y, w, t, s, c) => `<rect x="${x}" y="${y - 15}" width="${w}" height="30" rx="8" fill="var(--surface2)" stroke="${c}" stroke-width="1.6"/><text x="${x + 10}" y="${s ? y - 1 : y + 4}" fill="var(--text)" font-size="12" font-weight="600">${esc(t)}</text>${s ? `<text x="${x + 10}" y="${y + 11}" fill="var(--text2)" font-size="9.5">${esc(s)}</text>` : ""}`;
    const line = (x1, y1, x2, y2, c, dash) => `<path d="M${x1} ${y1} C${(x1 + x2) / 2} ${y1} ${(x1 + x2) / 2} ${y2} ${x2} ${y2}" fill="none" stroke="${c}" stroke-width="2"${dash ? ' stroke-dasharray="5 5"' : ""}/>`;
    setHtml($("#dl-viz"), `<svg class="dviz" viewBox="0 0 1100 ${H}" role="img" aria-label="Mesajın yolu">` + line(220, cy, 410, cy, "var(--accent)", r.will) +
      to.map((x, i) => { const y = to.length === 1 ? cy : 27 + i * (H - 54) / (to.length - 1), c = col[ST[x.st]] || "var(--text3)"; return line(690, cy, 820, y, c, ST[x.st] !== "ok") + box(820, y, 260, cut(x.cid, 30), `QoS ${x.qos} · ${x.st}${x.ms != null ? " · " + fmtMs(x.ms) : ""}${x.note ? " · " + x.note : ""}`, c); }).join("") +
      box(20, cy, 200, cut(r.from || "—", 24), r.will ? "son vasiyeti" : `QoS ${r.qos} ile yayınladı`, "var(--accent)") +
      `<rect x="410" y="${cy - 34}" width="280" height="68" rx="12" fill="var(--surface2)" stroke="var(--line2)"/><text x="550" y="${cy - 14}" text-anchor="middle" fill="var(--text3)" font-size="10">BROKER</text><text x="550" y="${cy + 5}" text-anchor="middle" fill="var(--text)" font-size="13" font-weight="700">${esc(cut(r.topic, 38))}</text><text x="550" y="${cy + 23}" text-anchor="middle" fill="var(--text2)" font-size="11">${esc(cut(r.value, 46))}</text>` +
      (to.length ? "" : `<text x="830" y="${cy + 4}" fill="var(--text3)" font-size="12">Bu konuya abone yok${r.retain ? "; mesaj saklandı" : "; mesaj kimseye gitmedi"}</text>`) + `</svg>` + (r.to.length > 6 ? `<p class="note">İlk 6 alıcı çizildi, toplam ${r.to.length}.</p>` : ""));
  },
  schedule: debounce(() => { if (App.current === "dagitim" && !Deliv.paused) Deliv.render(); }, 150),
  add(rows) {
    for (const r of rows) this.map.set(r.id, r);
    while (this.map.size > this.MAX) this.map.delete(this.map.keys().next().value);
    this.schedule();
  },
};

App.register("dagitim", {
  async init() {
    const D = Deliv;
    $("#dl-search").addEventListener("input", debounce(() => D.render(), 150));
    $("#dl-filter").addEventListener("change", () => D.render());
    $("#dl-pause").addEventListener("click", (e) => { D.paused = !D.paused; e.target.textContent = D.paused ? "Devam et" : "Duraklat"; e.target.classList.toggle("active", D.paused); if (!D.paused) D.render(); });
    $("#dl-clear").addEventListener("click", () => api("POST", "/api/broker/deliveries/clear"));
    $("#dl-table").addEventListener("click", (e) => { const id = Number(e.target.closest("tr[data-id]")?.dataset.id); if (id) { D.sel = D.sel === id ? null : id; D.render(); } });
    App.on("deliveries", (ev) => D.add(ev.rows));
    App.on("deliveries_cleared", () => { D.map.clear(); D.sel = null; D.render(); });
    D.add(await api("GET", "/api/broker/deliveries"));
  },
  show() { Deliv.render(); },
});
