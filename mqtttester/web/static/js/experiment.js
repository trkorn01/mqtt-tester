"use strict";
/* QoS deneyi: aynı bozuk hatta üç hizmet düzeyinin karşılaştırması. */

App.register("deney", {
  init() {
    const f = $("#ex-form");
    f.elements.loss.addEventListener("input", () => { $("#ex-loss").textContent = "%" + f.elements.loss.value; });
    f.addEventListener("submit", async (e) => {
      e.preventDefault();
      const btn = $("button[type=submit]", f);
      btn.disabled = true; btn.textContent = "Çalışıyor…";
      try { this.render(await api("POST", "/api/experiment", { count: Number(f.elements.count.value), loss: Number(f.elements.loss.value) })); } catch { /* toast */ }
      btn.disabled = false; btn.textContent = "Deneyi başlat";
    });
  },
  render(r) {
    const N = { 0: ["QoS 0", "En çok bir kez", "Gönder ve unut. Hat koptuğu an yoldaki mesaj kaybolur."], 1: ["QoS 1", "En az bir kez", "Onay gelmezse yeniden gönderir. Onay yolda kaybolduysa mesaj iki kez ulaşır."], 2: ["QoS 2", "Tam bir kez", "Dört adımlı el sıkışma sayesinde ne kayıp ne tekrar olur; bedeli daha çok paket."] };
    const cell = (x) => { const c = x.got === 0 ? "bad" : x.got > 1 ? "warn" : "ok", l = { ok: "hat sağlam", before: "mesaj varmadan koptu", after: "onay dönmeden koptu" }[x.line]; return `<span class="excell ${c}" title="Mesaj ${x.i}: ${l}, ${x.got} kez ulaştı"><b>${x.i}</b><small>${x.got === 0 ? "kayıp" : x.got > 1 ? "×" + x.got : "✓"}</small></span>`; };
    const hat = r.results[0].rows.map((x) => `<span class="excell ${x.line === "ok" ? "" : "cut"}" title="${{ ok: "Hat sağlam", before: "Mesaj varmadan koptu", after: "Onay dönmeden koptu" }[x.line]}"><b>${x.i}</b><small>${{ ok: "—", before: "✂ mesaj", after: "✂ onay" }[x.line]}</small></span>`).join("");
    $("#ex-out").innerHTML = `<div class="card"><h2>Hat <small>${r.count} mesajda ${r.cuts} kopma; üç düzey de aynı kopmaları yaşadı</small></h2><div class="exrow">${hat}</div></div>` +
      r.results.map((q) => `<div class="card"><h2>${N[q.qos][0]} <small>${N[q.qos][1]}</small><span class="grow"></span><span class="pill ${q.missing ? "bad" : "ok"}">${q.missing} kayıp</span><span class="pill ${q.dups ? "warn" : "ok"}">${q.dups} tekrar</span><span class="pill">${q.sends} gönderim</span></h2><div class="exrow">${q.rows.map(cell).join("")}</div><p class="note">${N[q.qos][2]}</p></div>`).join("") +
      `<div class="card"><h2>Hangisini seçmeli?</h2><p>Sık yenilenen ölçümler için QoS 0 ya da 1 yeter; bir sonraki değer zaten yolda. Sayaç ya da olay gibi kaybolmaması gereken veride QoS 1 kullanın ve tekrarı alıcıda ayıklayın. Tekrarı zararlı olan işlerde QoS 2 seçin.</p></div>`;
  },
});
