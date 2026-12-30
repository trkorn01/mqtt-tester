"use strict";
/* Yayınla: kullanıcı tanımlı butonlar, serbest yayın, QoS akışı ve yayın kaydı. */

const BTN_COLORS = ["#338ced", "#0aac23", "#dc3c3d", "#f2a600", "#9887ef", "#00a888", "#e24d8b", "#8a96a3"];
const FORMATS = { text: "Metin", json: "JSON", hex: "Hex" };
const opts = (o, v) => Object.entries(o).map(([k, n]) => `<option value="${k}"${String(v) === k ? " selected" : ""}>${esc(n)}</option>`).join("");
const buttonSummary = (b) => `${b.topic} = ${b.payload || "(boş)"} · Q${b.qos}${b.retain ? " · saklanır" : ""}`;
const pubBody = (b) => ({ topic: b.topic.trim(), payload: b.payload, format: b.format, qos: Number(b.qos), retain: !!b.retain, label: b.label || "", content_type: b.content_type || "", response_topic: (b.response_topic || "").trim(), correlation: b.correlation || "",
  message_expiry: b.message_expiry === "" || b.message_expiry == null ? null : Number(b.message_expiry), user_props: (b.user_props || "").split("\n").filter((l) => l.trim()).map((l) => { const i = l.indexOf("="); return i < 0 ? [l.trim(), ""] : [l.slice(0, i).trim(), l.slice(i + 1).trim()]; }) });

const Publisher = {
  buttons: [], editing: false, log: new Map(), last: null,

  async load() {
    const r = await api("GET", "/api/store/buttons"), K = "tesis/sebeke/kesici/komut", B = "tesis/bess/komut", c = { format: "text", qos: 1, retain: false };
    this.buttons = r.value || [
      { id: "demo-ac", label: "Kesici AÇ", color: "#0aac23", topic: K, payload: "AC", ...c, qos: 2, confirm: true }, { id: "demo-kapat", label: "Kesici KAPAT", color: "#dc3c3d", topic: K, payload: "KAPAT", ...c, qos: 2, confirm: true },
      { id: "demo-sarj", label: "Bataryayı şarj et", color: "#338ced", topic: B, payload: '{"guc_kw": -200}', ...c, format: "json", response_topic: "yanit/mqtt-tester", correlation: "sarj" }, { id: "demo-desarj", label: "Bataryadan 200 kW ver", color: "#f2a600", topic: B, payload: '{"guc_kw": 200}', ...c, format: "json", response_topic: "yanit/mqtt-tester", correlation: "desarj" },
      { id: "demo-oto", label: "Batarya otomatik", color: "#9887ef", topic: B, payload: '{"mod": "OTOMATIK"}', ...c, format: "json", response_topic: "yanit/mqtt-tester", correlation: "oto" },
    ];
  },
  async save() { await api("PUT", "/api/store/buttons", { value: this.buttons }); App.emit("buttons"); },

  btnHtml(b, tools = true) {
    return `<button type="button" class="cmdbtn" data-bid="${b.id}" style="--bc:${esc(b.color || BTN_COLORS[0])}" draggable="${this.editing && tools}" title="${esc(buttonSummary(b))}"><b>${esc(b.label)}</b><small>${esc(buttonSummary(b))}</small>` +
      (tools ? `<span class="tools"><span class="icon small" data-act="edit" title="Düzenle">✎</span><span class="icon small" data-act="copy" title="Kopyala">⧉</span><span class="icon small" data-act="del" title="Sil">✕</span></span>` : "") + `</button>`;
  },
  render() {
    const g = $("#cmd-grid");
    g.classList.toggle("editing", this.editing);
    g.innerHTML = this.buttons.map((b) => this.btnHtml(b)).join("") + `<button type="button" class="cmdbtn add" data-new>＋ Yeni buton</button>`;
    $("#btn-hint").textContent = this.editing ? "Düzenleme modu: sürükleyerek sıralayın, ✎ düzenle, ✕ sil" : "Tıklayınca mesaj yayınlanır";
    $("#btn-editmode").classList.toggle("active", this.editing);
  },
  async send(b) {
    if (b.confirm && !confirm(`"${b.label}" yayınlansın mı?\n${buttonSummary(b)}`)) return;
    try { this.result(await api("POST", "/api/client/publish", pubBody(b))); } catch { /* toast */ }
  },
  result(r) { toast(`${r.label || r.topic}: ${r.status_text}${r.detail ? " — " + r.detail : ""}`, r.status === "done" ? "ok" : r.status === "sent" ? "warn" : "err"); },

  fields(b) {
    return `<label class="span2">Konu<input name="topic" required spellcheck="false" list="q-topics" value="${esc(b.topic ?? "")}" placeholder="tesis/bess/komut"></label><label>Biçim<select name="format">${opts(FORMATS, b.format || "text")}</select></label>` +
      `<label class="span4">Mesaj<textarea name="payload" rows="3" spellcheck="false" placeholder="Boş + saklansın = saklanan mesajı siler">${esc(b.payload ?? "")}</textarea></label>` +
      `<label>QoS<select name="qos">${opts({ 0: "0 · en çok bir kez", 1: "1 · en az bir kez", 2: "2 · tam bir kez" }, b.qos ?? 1)}</select></label><label class="chk" style="align-self:center"><input type="checkbox" name="retain"${b.retain ? " checked" : ""}> Broker saklasın (RETAIN)</label>`;
  },
  read(form) { const b = {}; for (const el of form.elements) if (el.name) b[el.name] = el.type === "checkbox" ? el.checked : el.value; return b; },
  fill(b) { $("#q-fields").innerHTML = this.fields(b) + `<datalist id="q-topics"></datalist>`; for (const n of ["content_type", "message_expiry", "response_topic", "correlation", "user_props"]) $("#quick").elements[n].value = b[n] ?? ""; },

  editor(b = null, draft = null) {
    const isNew = !b;
    b = structuredClone(b || { id: uid(), label: "", color: BTN_COLORS[0], ...draft });
    Modal.open({
      title: isNew ? "Yeni yayın butonu" : "Butonu düzenle",
      body: `<div class="grid g3"><label class="span4">Buton adı<input name="label" required maxlength="80" value="${esc(b.label)}" placeholder="ör. Kesici KAPAT"></label>${this.fields(b)}</div>` +
        `<details style="margin-top:10px"${b.response_topic || b.message_expiry || b.content_type ? " open" : ""}><summary>MQTT 5 özellikleri</summary><div class="grid g3" style="margin-top:8px"><label>İçerik türü<input name="content_type" value="${esc(b.content_type ?? "")}"></label><label>Mesaj ömrü (s)<input name="message_expiry" type="number" min="0" value="${esc(b.message_expiry ?? "")}"></label><span></span><label>Yanıt konusu<input name="response_topic" value="${esc(b.response_topic ?? "")}"></label><label>Eşleştirme verisi<input name="correlation" value="${esc(b.correlation ?? "")}"></label></div></details>` +
        `<div class="lbl" style="margin-top:10px">Renk</div><div class="colorpick">${BTN_COLORS.map((c) => `<label><input type="radio" name="color" value="${c}"${c === b.color ? " checked" : ""}><span style="background:${c}"></span></label>`).join("")}</div><div class="checks"><label class="chk"><input type="checkbox" name="confirm"${b.confirm ? " checked" : ""}> Yayınlamadan önce onay sor</label></div>`,
      onOpen: (f) => f.elements.label.focus(),
      onSubmit: async (f) => {
        if (!f.reportValidity()) return false;
        const nb = { ...b, ...this.read(f), color: f.elements.color.value || BTN_COLORS[0] };
        if (/[+#]/.test(nb.topic)) throw new Error("Yayın konusunda + ve # kullanılamaz; onlar yalnız abonelik içindir");
        if (nb.format === "json") { try { JSON.parse(nb.payload); } catch (e) { throw new Error("JSON hatalı: " + e.message); } }
        const i = this.buttons.findIndex((x) => x.id === nb.id);
        if (i >= 0) this.buttons[i] = nb; else this.buttons.push(nb);
        await this.save(); this.render();
      },
    });
  },

  /** Son yayının adımlarını merdiven çizgisi olarak çizer */
  flow(r) {
    const seq = { 0: [["PUBLISH", 1]], 1: [["PUBLISH", 1], ["PUBACK", 0]], 2: [["PUBLISH", 1], ["PUBREC", 0], ["PUBREL", 1], ["PUBCOMP", 0]] }[r.qos], done = r.status === "done", H = 46 + seq.length * 40;
    const got = (n) => r.steps.find((s) => s.text.includes(n));
    $("#q-flow").innerHTML = `<svg viewBox="0 0 460 ${H}" class="dviz" role="img" aria-label="QoS akışı"><text x="60" y="16" text-anchor="middle" fill="var(--text)" font-size="12" font-weight="700">İstemci</text><text x="400" y="16" text-anchor="middle" fill="var(--text)" font-size="12" font-weight="700">Broker</text><path d="M60 24V${H - 4}M400 24V${H - 4}" stroke="var(--line2)" stroke-width="2"/>` +
      seq.map(([n, out], i) => {
        const y = 48 + i * 40, s = got(n), ok = s || (i === 0 && r.status !== "error") || done, c = ok ? (out ? "var(--tx)" : "var(--rx)") : "var(--text3)", [a, b, h] = out ? [64, 392, -8] : [396, 68, 8];
        return `<path d="M${a} ${y}H${b}M${b + h} ${y - 5}L${b} ${y}L${b + h} ${y + 5}" fill="none" stroke="${c}" stroke-width="2"${ok ? "" : ' stroke-dasharray="4 5"'}/><text x="230" y="${y - 6}" text-anchor="middle" fill="${ok ? "var(--text)" : "var(--text3)"}" font-size="12" font-family="Consolas,monospace">${n}${s ? ` · ${s.ms} ms` : ok ? "" : " · bekleniyor"}</text>`;
      }).join("") + `</svg><p><b class="st-${r.status}">${esc(r.status_text)}</b> ${r.detail ? "— " + esc(r.detail) : ""} <span class="muted mono">${esc(r.topic)}</span></p>`;
  },

  logRow(r) {
    return `<td class="num">${r.id}</td><td class="mono">${fmtTime(r.ts)}</td><td>${esc(r.label || "—")}</td><td class="ref">${esc(r.topic)}</td><td class="val" title="${esc(r.value)}">${esc(r.value.slice(0, 60)) || '<span class="muted">(boş)</span>'}</td><td class="num">${r.qos}${r.retain ? ' <span class="tag info">RETAIN</span>' : ""}</td><td><span class="st-${r.status}">${esc(r.status_text)}</span></td><td class="num">${r.rtt_ms ?? "—"}</td>` +
      `<td class="wrap">${r.detail ? `<b>${esc(r.detail)}</b><br>` : ""}<small>${r.steps.map((s) => `${s.ms} ms ${esc(s.text)}`).join(" · ")}</small></td>`;
  },
  renderLog() {
    const q = $("#cl-search").value.trim().toLowerCase();
    $("#cl-table tbody").innerHTML = [...this.log.values()].sort((a, b) => b.id - a.id).filter((r) => !q || `${r.label} ${r.topic} ${r.value} ${r.status_text} ${r.detail}`.toLowerCase().includes(q)).slice(0, 500).map((r) => `<tr data-cid="${r.id}">${this.logRow(r)}</tr>`).join("") ||
      `<tr><td colspan="9" class="muted" style="text-align:center;padding:16px">Henüz mesaj yayınlanmadı.</td></tr>`;
  },
  upsert(r) {
    this.log.set(r.id, r);
    if (this.log.size > 2000) this.log.delete(this.log.keys().next().value);
    this.flow(r);
    const tr = $(`#cl-table tr[data-cid="${r.id}"]`);
    if (tr) tr.innerHTML = this.logRow(r); else this.renderLog();
  },
};

App.register("yayin", {
  async init() {
    const P = Publisher, qf = $("#quick"), g = $("#cmd-grid");
    await P.load();
    P.render();
    P.fill({ topic: "tesis/bess/komut", payload: '{"guc_kw": -100}', format: "json", qos: 1, response_topic: "yanit/mqtt-tester", correlation: "istek-1" });
    for (const r of await api("GET", "/api/client/commands")) P.log.set(r.id, r);
    P.renderLog();
    $("#btn-new").addEventListener("click", () => P.editor());
    $("#btn-editmode").addEventListener("click", () => { P.editing = !P.editing; P.render(); });
    g.addEventListener("click", async (e) => {
      if (e.target.closest("[data-new]")) return P.editor();
      const b = P.buttons.find((x) => x.id === e.target.closest("[data-bid]")?.dataset.bid), act = e.target.closest("[data-act]")?.dataset.act;
      if (!b) return;
      if (act === "copy") { P.buttons.splice(P.buttons.indexOf(b) + 1, 0, { ...structuredClone(b), id: uid(), label: b.label + " (kopya)" }); await P.save(); return P.render(); }
      if (act === "del") { if (confirm(`"${b.label}" silinsin mi?`)) { P.buttons = P.buttons.filter((x) => x !== b); await P.save(); P.render(); } return; }
      if (act === "edit" || P.editing) return P.editor(b);
      P.send(b);
    });
    let drag = null;
    g.addEventListener("dragstart", (e) => { drag = e.target.closest("[data-bid]")?.dataset.bid; });
    g.addEventListener("dragover", (e) => { if (drag) e.preventDefault(); });
    g.addEventListener("drop", async (e) => {
      const to = e.target.closest("[data-bid]")?.dataset.bid, a = P.buttons;
      if (!drag || !to || to === drag) return;
      e.preventDefault();
      const [m] = a.splice(a.findIndex((x) => x.id === drag), 1);
      a.splice(a.findIndex((x) => x.id === to), 0, m);
      drag = null; await P.save(); P.render();
    });
    qf.addEventListener("submit", (e) => { e.preventDefault(); P.send(P.read(qf)); });
    $("#q-save").addEventListener("click", () => { if (qf.reportValidity()) P.editor(null, P.read(qf)); });
    $("#cl-search").addEventListener("input", debounce(() => P.renderLog(), 150));
    $("#cl-clear").addEventListener("click", () => api("POST", "/api/client/commands/clear"));
    $("#cl-export").addEventListener("click", () => csvDownload("mqtt-yayinlar", [["no", "gonderim", "buton", "konu", "deger", "qos", "retain", "durum", "sure_ms", "ayrinti", "adimlar"], ...[...P.log.values()].map((r) => [r.id, fmtDateTime(r.ts), r.label, r.topic, r.value, r.qos, r.retain ? 1 : 0, r.status_text, r.rtt_ms, r.detail, r.steps.map((s) => `${s.ms} ms ${s.text}`).join(" | ")])]));
    $("#raw-form").addEventListener("submit", async (e) => { e.preventDefault(); try { toast(`${(await api("POST", "/api/client/raw", { hex: e.target.hex.value })).bytes} bayt gönderildi`); } catch { /* toast */ } });
    App.on("command", (ev) => P.upsert(ev.rec));
    App.on("commands_cleared", () => { P.log.clear(); P.renderLog(); });
  },
  show() { $("#q-topics").innerHTML = [...Points.topics.keys()].filter((t) => !t.startsWith("$")).map((t) => `<option value="${esc(t)}">`).join(""); },
});
