"use strict";
/* İstemci ayarları + sağlık paneli + ağ testi. */

const SETTINGS_DEFAULTS = {
  host: "127.0.0.1", port: 1883,
  client: { client_id: "mqtt-tester", v: 5, clean: true, session_expiry: 0, keepalive: 30, user: "", password: "", save_password: false, connect_timeout: 5, receive_maximum: 0,
    will_on: true, will_topic: "istemci/mqtt-tester/durum", will_payload: "offline", will_qos: 1, will_retain: false, will_delay: 0 },
  health: { auto_reconnect: true, reconnect_interval: 5, reconnect_max: 0, stale_timeout: 0, rtt_warn_ms: 500 },
  subs: [{ filter: "#", qos: 1, no_local: false, rap: false, rh: 0 }],
  theme: "dark",
};
const GROUPS = ["client", "health"];
const NUM_SELECT = ["v", "will_qos"];

/** Yalnız değişince yazar; içinde bir düğmeye basılıyken dokunmaz (tıklama kaybolmasın). */
function setHtml(el, h) {
  if (el._h === h || el.matches(":active")) return;
  el._h = h; el.innerHTML = h;
}
const metric = (label, val, c = "") => `<div class="metric ${c}"><span>${label}</span><b>${val}</b></div>`;

const Settings = {
  async load() {
    let saved = null;
    try { saved = (await api("GET", "/api/store/settings")).value; } catch { /* varsayılan */ }
    const s = structuredClone(SETTINGS_DEFAULTS);
    if (saved) {
      Object.assign(s, saved);
      for (const g of GROUPS) s[g] = { ...SETTINGS_DEFAULTS[g], ...(saved[g] || {}) };
    }
    App.settings = s;
    $("#top-host").value = s.host;
    $("#top-port").value = s.port;
    if (saved?.theme) App.setTheme(saved.theme);
  },

  /** Parola ancak kullanıcı isterse diske gider; yoksa yalnız bu sekmede durur. */
  async persist(quiet = false) {
    const v = structuredClone(App.settings);
    if (!v.client.save_password) v.client.password = "";
    await api("PUT", "/api/store/settings", { value: v }, { quiet });
  },

  fill() {
    const s = App.settings, f = $("#settings"), flat = { ...s, ...s.client, ...s.health };
    for (const el of f.elements) {
      if (!el.name || !(el.name in flat)) continue;
      if (el.type === "checkbox") el.checked = !!flat[el.name]; else el.value = flat[el.name];
    }
    this.themeSeg();
  },
  themeSeg() { $$("#theme-seg button").forEach((b) => b.classList.toggle("on", b.dataset.themeSet === document.documentElement.dataset.theme)); },

  read() {
    const f = $("#settings"), s = structuredClone(App.settings);
    s.host = f.elements.host.value.trim();
    s.port = Number(f.elements.port.value);
    for (const g of GROUPS) for (const k of Object.keys(SETTINGS_DEFAULTS[g])) {
      const el = f.elements[k];
      s[g][k] = el.type === "checkbox" ? el.checked : el.type === "number" || NUM_SELECT.includes(k) ? Number(el.value) : el.type === "password" ? el.value : el.value.trim();
    }
    if (s.client.will_on && !s.client.will_topic) throw new Error("Son vasiyet için bir konu yazın");
    if (!s.client.client_id && s.client.v === 4 && !s.client.clean) throw new Error("MQTT 3.1.1'de kimliksiz istemci temiz başlamak zorundadır");
    return s;
  },

  async save() {
    if (!$("#settings").reportValidity()) return;
    let s;
    try { s = this.read(); } catch (e) { toast(e.message, "err"); return; }
    App.settings = s;
    try {
      await this.persist();
      await api("POST", "/api/client/options", s.health);
    } catch { return; }
    if (!$("#top-host").disabled) { $("#top-host").value = s.host; $("#top-port").value = s.port; }
    toast(App.isActive() ? "Kaydedildi. Bağlantı ve oturum ayarları bir sonraki bağlantıda geçerli olur" : "Ayarlar kaydedildi", "ok");
  },

  renderHealth(st) {
    const m = st.client, h = m.health, hs = App.settings.health;
    const titles = { ok: "İyi", warn: "Uyarı", bad: "Kötü", off: "Bağlı değil" }, subs = { ok: "Haberleşme sağlıklı", off: "Bağlantı yok" };
    const cls = (c, l = "warn") => (c ? l : "");
    setHtml($("#health-box"),
      `<div class="hbadge lvl-${h.level}"><span class="ring"></span><div><div class="big">${titles[h.level]}</div><div class="muted">${esc(h.issues[0] || subs[h.level] || "")}</div></div></div>` +
      (h.issues.length > 1 ? `<ul>${h.issues.slice(1).map((i) => `<li>${esc(i)}</li>`).join("")}</ul><br>` : "") + `<div class="metrics">` +
      metric("Bağlantı süresi", fmtDur(h.uptime)) + metric("Son paket", h.last_rx_age == null ? "—" : fmtDur(h.last_rx_age) + " önce") +
      metric("Son mesaj", h.last_data_age == null ? "—" : fmtDur(h.last_data_age) + " önce", cls(hs.stale_timeout && h.last_data_age > hs.stale_timeout)) +
      metric("PING süresi", fmtMs(h.rtt), cls(hs.rtt_warn_ms && h.rtt > hs.rtt_warn_ms)) + metric("Onay bekleyen yayın", h.pending, cls(h.pending > 0)) +
      metric("Önceki oturum", m.session_present == null ? "—" : m.session_present ? "sürdü" : "yok") +
      metric("Gelen mesaj", h.messages) + metric("Tekrar bayraklı (DUP)", h.dups, cls(h.dups > 0)) + metric("Konu sayısı", m.topics) +
      metric("Başarılı yayın", h.pub_ok) + metric("Başarısız yayın", h.pub_fail, cls(h.pub_fail > 0, "bad")) + metric("Gelen / giden paket", `${h.rx} / ${h.tx}`) +
      metric("Kopma", h.disconnects, cls(h.disconnects > 0)) + metric("Yeniden bağlanma", h.reconnect_in != null ? `${Math.ceil(h.reconnect_in)} s sonra` : h.reconnects) + `</div>` +
      (m.server ? `<p class="note">Broker'ın bildirdiği sınırlar: ${esc(m.server)}</p>` : ""));
    $("#st-ping").disabled = $("#st-cut").disabled = m.state !== "ready";
  },

  renderNet({ kind, r }) {
    $("#net-out").textContent = kind === "ping"
      ? `PING ${r.host}: ${r.received}/${r.sent} yanıt, %${r.loss} kayıp${r.avg != null ? `, min/ort/maks ${r.min}/${r.avg}/${r.max} ms` : ""}\n\n${r.output}`
      : r.open ? `PORT ${r.host}:${r.port} AÇIK — bağlantı ${r.ms} ms'de kuruldu ve hemen kapatıldı.` : `PORT ${r.host}:${r.port} KAPALI — ${r.error}`;
  },
};

App.register("ayarlar", {
  init() {
    Settings.fill();
    $("#set-save").addEventListener("click", () => Settings.save());
    $("#settings").addEventListener("submit", (e) => { e.preventDefault(); Settings.save(); });
    $$("#theme-seg button").forEach((b) => b.addEventListener("click", () => { App.setTheme(b.dataset.themeSet); App.settings.theme = b.dataset.themeSet; Settings.persist(true); }));
    $("#net-ping").addEventListener("click", () => App.ping());
    $("#net-port").addEventListener("click", () => App.portTest());
    $("#st-ping").addEventListener("click", () => api("POST", "/api/client/ping").catch(() => {}));
    $("#st-cut").addEventListener("click", () => api("POST", "/api/client/cut").then(() => toast("Bağlantı DISCONNECT gönderilmeden koparıldı", "warn")).catch(() => {}));
    App.on("net", (d) => Settings.renderNet(d));
    App.on("state", (st) => { if (App.current === "ayarlar") Settings.renderHealth(st); });
    App.on("theme", () => Settings.themeSeg());
  },
  show() {
    Settings.fill();
    $("#net-target").textContent = `${$("#top-host").value}:${$("#top-port").value}`;
    if (App.state) Settings.renderHealth(App.state);
  },
});
