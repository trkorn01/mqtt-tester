"use strict";
/* Saha simülatörü: sanal cihazlar ve tesis şeması. */

const Sim = {
  filled: false,
  STATE: { off: ["kapalı", ""], connecting: ["bağlanıyor", "warn"], on: ["bağlı", "ok"], frozen: ["dondu", "bad"], lost: ["koptu", "bad"] },
  render(st) {
    const s = st.sim, f = $("#sm-form");
    if (!this.filled) { this.filled = true; f.elements.host.value = s.target.host; f.elements.port.value = s.target.port; f.elements.user.value = s.target.user; f.elements.day.value = s.day; }
    for (const n of ["host", "port", "user", "password"]) f.elements[n].disabled = s.active;
    const h = Math.floor(s.hour);
    $("#sm-hour").textContent = `Santral saati ${pad(h)}:${pad(Math.floor((s.hour - h) * 60))}`;
    this.viz(s);
    setHtml($("#sm-list"), s.devices.map((d) => this.card(d)).join("") || `<p class="muted">Cihaz yok. <b>Demoya dön</b> altı cihazlı tesisi getirir.</p>`);
  },
  viz(s) {
    const p = s.plant, on = s.active, kw = (v) => (on ? `${Math.round(v)} kW` : "—");
    const box = (x, y, ic, t, v, c) => `<rect x="${x}" y="${y}" width="140" height="62" rx="10" fill="var(--surface2)" stroke="${c}" stroke-width="1.6"/><text x="${x + 14}" y="${y + 38}" font-size="22" fill="${c}">${ic}</text><text x="${x + 46}" y="${y + 25}" font-size="11" fill="var(--text2)">${t}</text><text x="${x + 46}" y="${y + 45}" font-size="15" font-weight="700" fill="var(--text)">${v}</text>`;
    /* v > 0: baraya doğru akar */
    const flow = (x1, y1, x2, y2, v) => { const a = on && Math.abs(v) > 1; return `<path d="M${x1} ${y1}L${x2} ${y2}" stroke="${a ? "var(--accent)" : "var(--line2)"}" stroke-width="3" fill="none"${a ? ` stroke-dasharray="8 7" class="${v > 0 ? "fl" : "fl rev"}"` : ""}/>`; };
    const c = p.closed ? "var(--bad)" : "var(--good)";
    setHtml($("#sm-viz"), `<svg class="dviz" viewBox="0 0 560 230" role="img" aria-label="Tesis güç akışı">` + flow(90, 72, 90, 115, p.pv) + flow(280, 72, 280, 115, p.batt) + flow(470, 72, 470, 115, p.grid) + flow(280, 165, 280, 115, -p.load) +
      `<path d="M30 115H530" stroke="var(--text2)" stroke-width="5" stroke-linecap="round"/><rect x="460" y="84" width="20" height="20" rx="3" fill="${p.closed ? c : "var(--surface)"}" stroke="${c}" stroke-width="2.5"/>` +
      box(20, 10, "☀", "Güneş", kw(p.pv), "var(--s4)") + box(210, 10, "▮", `Batarya %${Math.round(p.soc)}`, kw(p.batt), "var(--s3)") + box(400, 10, "⚡", "Şebeke", kw(p.grid), "var(--s1)") + box(210, 165, "⌂", "Tüketim", kw(p.load), "var(--s7)") +
      `<text x="490" y="99" font-size="11" fill="${c}">${p.closed ? "KAPALI" : "AÇIK"}</text></svg><p class="note">+ baraya verir, − baradan alır. Kesici açılınca bara enerjisiz kalır.</p>`);
  },
  card(d) {
    const [t, c] = this.STATE[d.state], on = d.state !== "off", b = (a, l, tip, cls = "") => `<button type="button" class="small ${cls}" data-a="${a}" data-i="${esc(d.id)}" title="${tip}">${l}</button>`;
    return `<div class="stream ${d.state === "off" ? "off" : c === "bad" ? "dead" : ""}"><h3>${esc(d.name || d.id)} <span class="tag ${c}">${t}</span><span class="tag">${esc(App.meta.kinds[d.kind][0])}</span></h3>` +
      `<div class="meta mono">${esc(d.topic)}/…</div><div class="meta">${esc(d.id)} · MQTT ${d.v === 5 ? "5.0" : "3.1.1"} · ${d.period} s'de bir · QoS ${d.qos}${d.retain ? " · saklanır" : ""} · canlı tutma ${d.keepalive || "kapalı"}${d.keepalive ? " s" : ""} · ${d.sent} yayın</div>` +
      (d.why ? `<div class="meta"><b>${esc(d.why)}</b></div>` : "") + `<div class="vals">${Object.entries(d.last).map(([k, v]) => `<div><span>${esc(k)}</span><b>${esc(v)}</b></div>`).join("")}</div>` +
      `<div class="row wrap" style="margin-top:8px">${d.state === "off" || d.state === "frozen" ? b("start", "Başlat", "Bağlanır ve yayına başlar", "primary") : ""}${on ? b("stop", "Kapat", "Düzgün kapanır: DISCONNECT gönderir, vasiyet yayınlanmaz") + b("cut", "Kabloyu çek", "Aniden kopar: broker vasiyeti hemen yayınlar") : ""}${d.state === "on" ? b("freeze", "Dondur", "TCP açık kalır ama ses kesilir: broker bunu canlı tutma süresiyle anlar") : ""}<span class="grow"></span>${b("edit", "✎", "Düzenle")}${b("del", "✕", "Sil", "danger")}</div></div>`;
  },
  editor(d) {
    const old = d?.id || "";
    d = d || { id: "cihaz-" + uid().slice(0, 4), kind: "ozel", topic: "tesis/yeni", name: "Yeni cihaz", period: 2, qos: 1, retain: false, v: 5, keepalive: 10, will_delay: 0, persistent: false, fields: [{ name: "sicaklik", lo: 18, hi: 32, mode: "sinus" }, { name: "nem", lo: 40, hi: 60, mode: "rastgele" }] };
    const kinds = Object.fromEntries(Object.entries(App.meta.kinds).map(([k, v]) => [k, v[0]]));
    Modal.open({
      title: old ? "Cihazı düzenle" : "Cihaz ekle",
      body: `<div class="grid g3"><label>Tür<select name="kind">${opts(kinds, d.kind)}</select></label><label>Ad<input name="name" maxlength="80" value="${esc(d.name)}"></label><label>İstemci kimliği<input name="id" required maxlength="60" value="${esc(d.id)}"></label>` +
        `<label class="span2">Ana konu<input name="topic" required spellcheck="false" value="${esc(d.topic)}"><small>Altına /olcum, /durum ve gerekiyorsa /komut eklenir</small></label><label>Yayın aralığı (s)<input name="period" type="number" step="any" min="0.1" max="86400" required value="${d.period}"></label>` +
        `<label>Ölçüm QoS<select name="qos">${opts({ 0: "0", 1: "1", 2: "2" }, d.qos)}</select></label><label>MQTT sürümü<select name="v">${opts({ 4: "3.1.1", 5: "5.0" }, d.v)}</select></label><label>Canlı tutma (s)<input name="keepalive" type="number" min="0" max="65535" required value="${d.keepalive}"></label>` +
        `<label>Vasiyet gecikmesi (s)<input name="will_delay" type="number" min="0" max="86400" required value="${d.will_delay}"><small>MQTT 5</small></label><label class="chk" style="align-self:center"><input type="checkbox" name="retain"${d.retain ? " checked" : ""}> Ölçümler saklansın</label><label class="chk" style="align-self:center"><input type="checkbox" name="persistent"${d.persistent ? " checked" : ""}> Kalıcı oturum</label></div>` +
        `<div id="sm-fields" style="margin-top:10px"><label class="lbl">Alanlar <small>her satır: ad; en düşük; en yüksek; biçim (${App.meta.modes.join(", ")})</small><textarea name="fields" rows="4" style="width:100%" spellcheck="false">${esc(d.fields.map((x) => [x.name, x.lo, x.hi, x.mode].join("; ")).join("\n"))}</textarea></label></div>`,
      onOpen: (f) => { const t = () => $("#sm-fields").classList.toggle("hidden", f.elements.kind.value !== "ozel"); f.elements.kind.addEventListener("change", t); t(); },
      onSubmit: async (f) => {
        if (!f.reportValidity()) return false;
        const cfg = Publisher.read(f);
        for (const n of ["period", "qos", "v", "keepalive", "will_delay"]) cfg[n] = Number(cfg[n]);
        cfg.fields = cfg.kind !== "ozel" ? [] : cfg.fields.split("\n").filter((l) => l.trim()).map((l, i) => {
          const [name, lo, hi, mode] = l.split(";").map((x) => x.trim()), num = (x) => Number(String(x ?? "").replace(",", "."));
          if (!name || !Number.isFinite(num(lo)) || !Number.isFinite(num(hi))) throw new Error(`${i + 1}. satır: ad; en düşük; en yüksek; biçim`);
          return { name, lo: num(lo), hi: num(hi), mode: mode || "sinus" };
        });
        await api("POST", "/api/sim/save", { old, cfg }, { quiet: true });
        App.refresh();
      },
    });
  },
};

App.register("sim", {
  init() {
    const act = (id, a) => api("POST", "/api/sim/action", { id, act: a }).then(() => App.refresh()).catch(() => {});
    $$("[data-all]").forEach((b) => b.addEventListener("click", () => act("*", b.dataset.all)));
    $("#sm-add").addEventListener("click", () => Sim.editor());
    $("#sm-demo").addEventListener("click", () => { if (confirm("Cihaz listesi demo tesisle değiştirilsin mi? Eklediğiniz cihazlar silinir.")) api("POST", "/api/sim/demo").then(() => App.refresh()).catch(() => {}); });
    $("#sm-import").addEventListener("click", () => $("#sm-file").click());
    $("#sm-file").addEventListener("change", async (e) => {
      const f = e.target.files[0]; e.target.value = "";
      if (!f) return;
      let j; try { j = JSON.parse(await f.text()); } catch { toast("Dosya geçerli bir JSON değil", "err"); return; }
      try { await api("POST", "/api/sim/import", j); Sim.filled = false; toast("Cihazlar yüklendi", "ok"); App.refresh(); } catch { /* toast */ }
    });
    $("#sm-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const b = Publisher.read(e.target), s = App.state.sim;
      const body = s.active ? { ...s.target, password: b.password, day: Number(b.day) } : { ...b, port: Number(b.port), day: Number(b.day) };
      try { await api("POST", "/api/sim/target", body); toast("Uygulandı", "ok"); } catch { /* toast */ }
    });
    $("#sm-list").addEventListener("click", (e) => {
      const b = e.target.closest("[data-a]"); if (!b) return;
      const { a, i } = b.dataset;
      if (a === "edit") Sim.editor(App.state.sim.devices.find((d) => d.id === i));
      else if (a === "del") { if (confirm(`${i} silinsin mi?`)) api("POST", "/api/sim/delete", { id: i, act: "" }).then(() => App.refresh()).catch(() => {}); }
      else act(i, a);
    });
    App.on("state", (st) => { if (App.current === "sim") Sim.render(st); });
  },
  show() { if (App.state) Sim.render(App.state); },
});
