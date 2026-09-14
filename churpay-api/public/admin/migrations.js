(function () {
  const el = (tag, text) => {
    const n = document.createElement(tag);
    if (text !== undefined) n.textContent = text;
    return n;
  };
  const button = (label, run) => {
    const b = el("button", label);
    b.className = "btn";
    b.type = "button";
    b.onclick = () => run(b);
    return b;
  };
  function field(parent, label, type = "text", options = []) {
    const wrap = el("label", label);
    wrap.className = "planning-field";
    const input = el(type === "select" ? "select" : "input");
    if (type !== "select") input.type = type;
    options.forEach((o) => {
      const option = el("option", o.label);
      option.value = o.value;
      input.append(option);
    });
    wrap.append(input);
    parent.append(wrap);
    return input;
  }
  async function render(root, { request }) {
    root.classList.add("planning-workspace");
    const notice = el("p", "Loading imports…");
    notice.setAttribute("role", "status");
    root.append(notice);
    const content = el("div");
    root.append(content);
    const format = await import("/admin/import-format.mjs");
    const pack = await import("/admin/church-center-pack.mjs?v=20260914cc1");
    let selected = null,
      parsed = null,
      rows = null,
      mappingControls = {};
    const run = async (fn, b) => {
      if (b) b.disabled = true;
      try {
        notice.textContent = "Working…";
        await fn();
      } catch (e) {
        notice.textContent = e.message;
        notice.setAttribute("role", "alert");
      } finally {
        if (b) b.disabled = false;
      }
    };
    content.append(
      el(
        "p",
        "Rehearse with a copy of the export first. Imports preserve source IDs. New services and schedules start as drafts. Gift, attendance, booking and document history is kept separately for reconciliation before cutover."
      )
    );
    // ---- Move from Church Center: drop the exports, we work out the rest ----
    const mover = el("section");
    mover.className = "planning-item church-center-move";
    mover.append(
      el("strong", "Move from Church Center"),
      el(
        "p",
        "Export from Church Center (Planning Center): the People list as CSV with Person ID, household and campus columns; Groups › members; and Giving › donations. Choose all the files at once. People already on Churpay with the same email or phone are linked, not duplicated. Giving history is kept for statements and reconciliation; it does not charge anyone or post to the ledger."
      )
    );
    const moverForm = el("div");
    moverForm.className = "planning-toolbar";
    const moverName = field(moverForm, "Migration name");
    moverName.value = "Church Center move · " + new Date().toISOString().slice(0, 10);
    const moverDates = field(moverForm, "Date format in the exports", "select", [
      { value: "MDY", label: "Month / day / year (Church Center default)" },
      { value: "DMY", label: "Day / month / year" },
      { value: "ISO", label: "YYYY-MM-DD" },
    ]);
    const moverFiles = field(moverForm, "Church Center exports (CSV)", "file");
    moverFiles.multiple = true;
    moverFiles.accept = ".csv";
    mover.append(moverForm);
    const moverReview = el("div");
    mover.append(moverReview);
    let packResult = null;
    async function readPack() {
      const chosen = Array.from(moverFiles.files || []);
      if (!chosen.length) { packResult = null; moverReview.replaceChildren(); return; }
      const files = [];
      for (const file of chosen) {
        if (file.size > 40 * 1024 * 1024) throw new Error(file.name + " is over 40 MB. Export it in parts.");
        files.push({ name: file.name, text: await file.text() });
      }
      packResult = pack.convertPack(files, { dateFormat: moverDates.value });
      moverReview.replaceChildren();
      const list = el("ul");
      for (const k of packResult.kinds) {
        list.append(el("li", k.name + " → " + (k.kind ? { people: "People", groups: "Groups", donations: "Giving", households: "Households" }[k.kind] : "not recognised") + " · " + k.rows + " rows"));
      }
      const s = packResult.summary;
      const counts = el("p", [
        s.person + " people", s.households + " households", s.child + " children with a pickup adult",
        s.campus + " campuses", s.group + " groups", s.group_member + " memberships",
        s.gift_history + " gifts" + (s.giftTotal ? " totalling R " + s.giftTotal.toLocaleString("en-ZA", { minimumFractionDigits: 2 }) : ""),
      ].join(" · "));
      moverReview.append(list, counts);
      if (packResult.warnings.length) {
        const warn = el("details");
        warn.append(el("summary", packResult.warnings.length + " note" + (packResult.warnings.length === 1 ? "" : "s") + " to read before you run"));
        const wl = el("ul");
        packResult.warnings.slice(0, 60).forEach((w) => wl.append(el("li", w)));
        if (packResult.warnings.length > 60) wl.append(el("li", "…and " + (packResult.warnings.length - 60) + " more."));
        warn.append(wl);
        moverReview.append(warn);
      }
      notice.textContent = packResult.rows.length + " records ready to prepare.";
    }
    moverFiles.onchange = () => run(readPack);
    moverDates.onchange = () => { if (moverFiles.files && moverFiles.files.length) run(readPack); };
    mover.append(
      button("Prepare migration", (b) =>
        run(async () => {
          if (!packResult || !packResult.rows.length) throw new Error("Choose the Church Center exports first.");
          if (!moverName.value.trim()) throw new Error("Name this migration.");
          const created = await request("/api/admin/migrations", {
            method: "POST",
            body: { name: moverName.value.trim(), source: "planning_center" },
          });
          const id = created.batch.id;
          for (let offset = 0; offset < packResult.rows.length; offset += 4000) {
            await request("/api/admin/migrations/" + id + "/rows", {
              method: "POST",
              body: { rows: packResult.rows.slice(offset, offset + 4000) },
            });
            notice.textContent = Math.min(offset + 4000, packResult.rows.length) + " of " + packResult.rows.length + " records uploaded.";
          }
          const preview = await request("/api/admin/migrations/" + id + "/preview", { method: "POST" });
          selected = created.batch;
          await loadBatches();
          await open(id);
          notice.textContent = preview.ok
            ? preview.rowCount + " records checked and ready. Review the counts, then run the import. Undo is one click if the rehearsal is wrong."
            : "Some records point at missing sources: " + preview.errors.slice(0, 5).map((x) => x.externalId + ": " + x.error).join("; ");
          detail.scrollIntoView({ behavior: "smooth", block: "start" });
        }, b)
      )
    );
    content.append(mover);

    const create = el("div");
    create.className = "planning-toolbar";
    const name = field(create, "Migration name");
    const source = field(create, "Source system");
    source.value = "planning_center";
    create.append(
      button("Create draft", (b) =>
        run(async () => {
          const result = await request("/api/admin/migrations", {
            method: "POST",
            body: { name: name.value, source: source.value },
          });
          selected = result.batch;
          await loadBatches();
          await open(selected.id);
        }, b)
      )
    );
    content.append(create);
    const batches = el("div"),
      detail = el("div");
    content.append(batches, detail);
    async function loadBatches() {
      const data = await request("/api/admin/migrations");
      batches.replaceChildren();
      for (const batch of data.batches) {
        const row = el("div");
        row.className = "planning-item";
        row.append(
          el("strong", batch.name),
          el(
            "p",
            `${batch.status.toLowerCase()} · ${batch.applied_count} processed · ${batch.error_count} errors · ${batch.row_count} total`
          ),
          button("Open migration", (b) => run(() => open(batch.id), b))
        );
        batches.append(row);
      }
      notice.textContent = "Imports loaded.";
    }
    async function open(id, offset = 0) {
      const data = await request("/api/admin/migrations/" + id + "?offset=" + offset);
      selected = data.batch;
      detail.replaceChildren();
      detail.append(el("h3", selected.name), el("p", data.note));
      if (selected.status === "DRAFT") {
        const upload = el("div");
        upload.className = "planning-toolbar";
        const file = field(upload, "Export file · CSV or prepared JSON", "file");
        file.accept = ".csv,.json";
        const entity = field(
          upload,
          "CSV record type",
          "select",
          Object.keys(format.importFields).map((x) => ({ value: x, label: x.replaceAll("_", " ") }))
        );
        const dates = field(upload, "Source date format", "select", [
          { value: "ISO", label: "YYYY-MM-DD" },
          { value: "MDY", label: "Month / day / year" },
          { value: "DMY", label: "Day / month / year" },
        ]);
        detail.append(upload);
        const mapping = el("div");
        mapping.className = "planning-toolbar";
        detail.append(mapping);
        function map() {
          if (!parsed) return;
          mapping.replaceChildren();
          mappingControls = {};
          const suggested = format.suggestMapping(parsed.headers, entity.value);
          for (const key of ["externalId", ...format.importFields[entity.value]]) {
            const control = field(mapping, key.replace(/([A-Z])/g, " $1"), "select", [
              { value: "", label: "Not mapped" },
              ...parsed.headers.map((h) => ({ value: h, label: h })),
            ]);
            control.value = suggested[key] || "";
            mappingControls[key] = control;
          }
        }
        entity.onchange = map;
        file.onchange = () =>
          run(async () => {
            const chosen = file.files[0];
            if (!chosen) return;
            if (chosen.size > 20 * 1024 * 1024) throw new Error("Split files larger than 20 MB into smaller exports.");
            const text = await chosen.text();
            if (chosen.name.endsWith(".json")) {
              const data = JSON.parse(text);
              rows = Array.isArray(data) ? data : data.rows;
              if (!Array.isArray(rows)) throw new Error("Prepared JSON needs a rows array.");
              parsed = null;
              mapping.replaceChildren();
              notice.textContent = rows.length + " prepared records ready to upload.";
            } else {
              parsed = format.parseCsv(text);
              rows = null;
              map();
              notice.textContent = parsed.rows.length + " CSV rows. Review the column mapping before upload.";
            }
          });
        detail.append(
          button("Upload mapped records", (b) =>
            run(async () => {
              const normalized = parsed
                ? format.convertCsv(parsed, {
                    entity: entity.value,
                    mapping: Object.fromEntries(Object.entries(mappingControls).map(([k, v]) => [k, v.value])),
                    dateFormat: dates.value,
                  })
                : rows;
              if (!normalized?.length) throw new Error("Choose a CSV or JSON file first.");
              for (let offset = 0; offset < normalized.length; offset += 4000) {
                await request("/api/admin/migrations/" + id + "/rows", {
                  method: "POST",
                  body: { rows: normalized.slice(offset, offset + 4000) },
                });
                notice.textContent = Math.min(offset + 4000, normalized.length) + " records uploaded.";
              }
              await open(id);
              await loadBatches();
            }, b)
          )
        );
      }
      const actions = el("div");
      actions.className = "planning-toolbar";
      detail.append(actions);
      if (["READY", "PARTIAL", "COMPLETED"].includes(selected.status))
        actions.append(
          button("Correct source files", (b) =>
            run(async () => {
              await request("/api/admin/migrations/" + id + "/reopen", { method: "POST" });
              await open(id);
              notice.textContent = "Upload corrected files. Previously applied records will be kept.";
            }, b)
          )
        );
      actions.append(
        button("Preview and reconcile counts", (b) =>
          run(async () => {
            const result = await request("/api/admin/migrations/" + id + "/preview", { method: "POST" });
            await open(id);
            notice.textContent = result.ok
              ? `${result.rowCount} records ready. Review the counts, then run the import.`
              : result.errors.map((x) => x.externalId + ": " + x.error).join("\n");
          }, b)
        )
      );
      if (["READY", "RUNNING", "PARTIAL", "COMPLETED"].includes(selected.status)) {
        actions.append(
          button("Run / resume import", (b) =>
            run(async () => {
              let result;
              do {
                result = await request("/api/admin/migrations/" + id + "/execute", { method: "POST", body: {} });
                notice.textContent =
                  result.applied + " processed; " + result.pending + " pending; " + result.errors + " errors.";
              } while (result.pending > 0 && root.isConnected);
              await open(id);
              await loadBatches();
            }, b)
          ),
          button("Retry corrected errors", (b) =>
            run(async () => {
              await request("/api/admin/migrations/" + id + "/execute", {
                method: "POST",
                body: { retryErrors: true },
              });
              await open(id);
            }, b)
          )
        );
        const undo = el("details");
        undo.append(el("summary", "Undo imported records"));
        undo.append(
          el(
            "p",
            "Only unchanged records created by this batch are removed. Existing linked records and records edited since import are preserved."
          )
        );
        undo.append(
          button("Undo unchanged imported records", (b) =>
            run(async () => {
              let result;
              do {
                result = await request("/api/admin/migrations/" + id + "/undo", { method: "POST", body: {} });
              } while (result.remaining > 0 && result.undone > 0 && root.isConnected);
              await open(id);
              await loadBatches();
              notice.textContent = result.conflicts.length
                ? "Some records were changed or used later and have been preserved. Review the errors."
                : "Undo completed.";
            }, b)
          )
        );
        if (data.rows.some((row) => row.status === "APPLIED" && row.error)) {
          undo.append(
            button("Recheck preserved records", (b) =>
              run(async () => {
                let result = await request("/api/admin/migrations/" + id + "/undo", {
                  method: "POST",
                  body: { retryConflicts: true },
                });
                while (result.remaining > 0 && result.undone > 0 && root.isConnected) {
                  result = await request("/api/admin/migrations/" + id + "/undo", { method: "POST", body: {} });
                }
                await open(id);
                await loadBatches();
                notice.textContent = result.conflicts.length
                  ? "Records with later changes or dependencies are still preserved. Rechecking never overrides those protections."
                  : "Reviewed undo completed.";
              }, b)
            )
          );
        }
        detail.append(undo);
      }
      const counts = el("ul");
      for (const c of data.counts)
        counts.append(el("li", `${c.entity.replaceAll("_", " ")} · ${c.status.toLowerCase()}: ${c.count}`));
      detail.append(counts);
      const t = el("table");
      t.className = "planning-table";
      const head = el("tr");
      ["Record type", "Source ID", "Status", "Error"].forEach((x) => head.append(el("th", x)));
      t.append(head);
      for (const row of data.rows) {
        const tr = el("tr");
        [row.entity, row.external_id, row.status, row.error || ""].forEach((x) => tr.append(el("td", x)));
        t.append(tr);
      }
      detail.append(t);
      const pages = el("div");
      pages.className = "planning-toolbar";
      const prev = button("Previous records", (b) => run(() => open(id, Math.max(0, offset - 100)), b)),
        next = button("Next records", (b) => run(() => open(id, offset + 100), b));
      prev.disabled = offset === 0;
      next.disabled = data.rows.length < 100;
      pages.append(
        prev,
        next,
        button("Download full result report", (b) =>
          run(async () => {
            let all = [],
              part;
            for (let offset = 0; ; offset += 100) {
              part = await request("/api/admin/migrations/" + id + "?offset=" + offset);
              all.push(...part.rows);
              if (part.rows.length < 100) break;
            }
            const blob = new Blob([format.reportCsv(all)], { type: "text/csv" }),
              url = URL.createObjectURL(blob),
              link = el("a");
            link.href = url;
            link.download = "churpay-migration-results.csv";
            link.click();
            setTimeout(() => URL.revokeObjectURL(url), 1000);
            notice.textContent = "Result report downloaded.";
          }, b)
        )
      );
      detail.append(pages);
      const mapping = el("details");
      mapping.append(el("summary", "Resolve an existing-person duplicate"));
      const external = field(mapping, "Source person ID"),
        personSearch = field(mapping, "Search existing person"),
        people = field(mapping, "Choose existing person", "select");
      mapping.append(
        button("Find person", (b) =>
          run(async () => {
            const result = await request(
              "/api/admin/church-life/member-profiles?limit=50&search=" + encodeURIComponent(personSearch.value)
            );
            people.replaceChildren();
            for (const person of result.profiles) {
              const o = el("option", person.fullName + " · " + (person.memberId || ""));
              o.value = person.memberPk;
              people.append(o);
            }
          }, b)
        ),
        button("Link source ID to this person", (b) =>
          run(async () => {
            await request("/api/admin/migrations/" + id + "/map-person", {
              method: "POST",
              body: { externalId: external.value, memberPk: people.value },
            });
            notice.textContent = "Source ID linked. Retry the import errors.";
          }, b)
        )
      );
      detail.append(mapping);
    }
    const history = el("details");
    history.append(
      el("summary", "Search imported history"),
      el("p", "Source history supports reconciliation. It does not create ledger entries or active event bookings.")
    );
    const search = field(history, "Person, description or source ID");
    const results = el("div");
    async function loadHistory(offset = 0) {
      const data = await request(
        "/api/admin/migrations/history/search?search=" + encodeURIComponent(search.value) + "&offset=" + offset
      );
      results.replaceChildren();
      results.append(el("p", data.meta.count + " matching records"));
      const table = el("table"),
        head = el("tr");
      table.className = "planning-table";
      ["Type", "Source ID", "Person", "Date", "Description", "Amount"].forEach((text) => head.append(el("th", text)));
      table.append(head);
      for (const item of data.history) {
        const row = el("tr");
        [
          item.entity.replaceAll("_", " "),
          item.external_id,
          item.full_name || "Unlinked",
          item.occurred_at ? new Date(item.occurred_at).toLocaleDateString() : "Not supplied",
          item.description || "",
          item.amount == null ? "" : item.currency + " " + Number(item.amount).toFixed(2),
        ].forEach((text) => row.append(el("td", text)));
        table.append(row);
      }
      const wrap = el("div");
      wrap.className = "table-scroll";
      wrap.append(table);
      results.append(wrap);
      const previous = button("Previous history", (b) => run(() => loadHistory(Math.max(0, offset - 100)), b));
      const next = button("Next history", (b) => run(() => loadHistory(offset + 100), b));
      previous.disabled = offset === 0;
      next.disabled = offset + data.history.length >= data.meta.count;
      results.append(previous, next);
      notice.textContent = "Imported history loaded.";
    }
    history.append(
      button("Search history", (b) => run(() => loadHistory(), b)),
      results
    );
    content.append(history);
    await run(loadBatches);
  }
  window.ChurpayMigrations = { render };
})();
