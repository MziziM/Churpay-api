(function () {
  "use strict";
  const el = (tag, text) => {
    const n = document.createElement(tag);
    if (text !== undefined) n.textContent = text;
    return n;
  };
  function button(label, fn) {
    const b = el("button", label);
    b.type = "button";
    b.className = "btn";
    b.onclick = () => fn(b);
    return b;
  }
  function field(parent, label, value = "", type = "text", options = []) {
    const l = el("label", label);
    l.className = "planning-field";
    const input = el(type === "textarea" ? "textarea" : type === "select" ? "select" : "input");
    if (!["textarea", "select"].includes(type)) input.type = type;
    options.forEach((o) => {
      const n = el("option", o.label);
      n.value = o.value;
      input.append(n);
    });
    input.value = value ?? "";
    l.append(input);
    parent.append(l);
    return input;
  }
  async function render(root, { request, profile, registerCleanup }) {
    root.classList.add("planning-workspace");
    const notice = el("p", "Loading children…");
    notice.setAttribute("role", "status");
    root.append(notice);
    const body = el("div");
    root.append(body);
    let generation = 0;
    const run = async (fn, b) => {
      if (b) b.disabled = true;
      try {
        notice.textContent = "Working…";
        await fn();
        notice.textContent = "";
        notice.removeAttribute("role");
      } catch (e) {
        notice.textContent = e.message;
        notice.setAttribute("role", "alert");
      } finally {
        if (b) b.disabled = false;
      }
    };
    const supervisor = ["admin", "super"].includes(profile?.role);
    const gradeSelection = new Map();
    const controls = el("form");
    controls.className = "planning-toolbar";
    const search = field(controls, "Find a child or parent");
    const find = el("button", "Search children");
    find.className = "btn";
    find.type = "submit";
    controls.append(find);
    body.append(controls);
    const list = el("div"),
      detail = el("div");
    body.append(list, detail);
    const bulk = el("section");
    if (supervisor) body.append(bulk);
    function renderGradeSelection() {
      bulk.replaceChildren();
      bulk.append(el("h3", "Grade promotion"), el("p", gradeSelection.size + " children selected across directory pages. Review the next grade for each child before applying."));
      if (!gradeSelection.size) return;
      for (const selected of gradeSelection.values()) {
        const row = el("div"); row.className = "planning-toolbar";
        const input = field(row, selected.name + " · next grade", selected.grade);
        input.oninput = () => {selected.grade = input.value;};
        row.append(button("Remove " + selected.name, () => {gradeSelection.delete(selected.id); renderGradeSelection(); run(load);}));
        bulk.append(row);
      }
      bulk.append(button("Apply reviewed grades", b => run(async () => {
        const result = await request("/api/admin/children/promote-grades", {method:"POST",body:{children:[...gradeSelection.values()].map(({id,version,grade})=>({id,version,grade}))}});
        gradeSelection.clear(); renderGradeSelection(); await load(); detail.replaceChildren();
        notice.textContent = result.count + " grades updated. All selected records were saved together.";
      }, b)), button("Clear selection", () => {gradeSelection.clear();renderGradeSelection();run(load);}));
    }
    if (supervisor) renderGradeSelection();
    let offset = 0;
    let resources = [];
    try {
      const data = await request("/api/admin/children/rooms");
      resources = data.resources || [];
    } catch (e) {
      notice.textContent = e.message;
    }
    async function openChild(id) {
      const data = await request("/api/admin/children/" + id + "/safety");
      let child = data.child,
        collectors = data.collectors.map((x) => ({ memberPk: x.member_pk, name: x.full_name, status: x.status }));
      detail.replaceChildren();
      detail.append(el("h3", child.child_name + " · safety information"));
      const form = el("form");
      form.className = "planning-toolbar";
      const allergy = field(form, "Allergy status", child.allergy_status, "select", [
          { value: "UNKNOWN", label: "Not yet confirmed" },
          { value: "NONE", label: "No known allergies" },
          { value: "RECORDED", label: "Allergies recorded" },
        ]),
        notes = field(form, "Allergy details", child.allergy_notes, "textarea"),
        medical = field(form, "Medical instructions", child.medical_notes, "textarea"),
        name = field(form, "Emergency contact", child.emergency_contact_name),
        phone = field(form, "Emergency phone", child.emergency_contact_phone),
        room = field(form, "Assigned room", child.room_id || "", "select", [
          { label: "Unassigned", value: "" },
          ...resources.map((r) => ({ value: r.id, label: r.name + " · capacity " + (r.capacity || "not set") })),
        ]);
      const save = el("button", "Save safety information");
      save.type = "submit";
      save.className = "btn";
      form.append(save);
      form.onsubmit = (e) => {
        e.preventDefault();
        run(async () => {
          const result = await request("/api/admin/children/" + id + "/safety", {
            method: "PUT",
            body: {
              version: child.safety_version,
              allergyStatus: allergy.value,
              allergyNotes: notes.value,
              medicalNotes: medical.value,
              emergencyContactName: name.value,
              emergencyContactPhone: phone.value,
              roomId: room.value || null,
            },
          });
          child = result.child;
          notice.textContent = "Safety information saved.";
        }, save);
      };
      detail.append(form);
      detail.append(
        el("h3", "Collectors"),
        el(
          "p",
          child.collectors_reviewed_at
            ? "Last reviewed " + new Date(child.collectors_reviewed_at).toLocaleString()
            : "A supervisor must review collectors before this child can be released."
        )
      );
      const collectorsArea = el("div");
      detail.append(collectorsArea);
      function drawCollectors() {
        collectorsArea.replaceChildren();
        collectors.forEach((c, index) => {
          const row = el("div");
          row.className = "planning-toolbar";
          row.append(el("strong", c.name));
          const status = field(row, "Permission", c.status, "select", [
            { value: "APPROVED", label: "Approved" },
            { value: "PROHIBITED", label: "Not permitted" },
          ]);
          status.disabled = !supervisor;
          status.onchange = () => (c.status = status.value);
          if (supervisor)
            row.append(
              button("Remove from review", () => {
                collectors.splice(index, 1);
                drawCollectors();
              })
            );
          collectorsArea.append(row);
        });
      }
      drawCollectors();
      if (supervisor) {
        const review = el("div");
        review.className = "planning-toolbar";
        const query = field(review, "Find a collector by name, phone or ID"),
          people = field(review, "Choose collector", "", "select");
        review.append(
          button("Find people", (b) =>
            run(async () => {
              const results = await request(
                "/api/admin/church-life/member-profiles?search=" + encodeURIComponent(query.value) + "&limit=50"
              );
              people.replaceChildren();
              for (const person of results.profiles || []) {
                const o = el("option", person.fullName + " · " + (person.memberId || ""));
                o.value = person.memberPk;
                o.dataset.name = person.fullName;
                people.append(o);
              }
              notice.textContent = (results.profiles || []).length + " matching people.";
            }, b)
          ),
          button("Add collector to review", () => {
            if (people.value && !collectors.some((x) => x.memberPk === people.value)) {
              collectors.push({
                memberPk: people.value,
                name: people.selectedOptions[0].dataset.name,
                status: "APPROVED",
              });
              drawCollectors();
            }
          })
        );
        const basis = field(review, "Review evidence · guardian agreement or authorised record", "", "textarea");
        review.append(
          button("Save collector permissions", (b) =>
            run(async () => {
              const result = await request("/api/admin/children/" + id + "/collectors", {
                method: "PUT",
                body: { version: child.safety_version, collectors, reviewReason: basis.value },
              });
              child.safety_version = result.safety_version;
              notice.textContent = "Collector permissions reviewed and saved.";
            }, b)
          )
        );
        detail.append(review);
        const gradeForm = el("div");
        gradeForm.className = "planning-toolbar";
        const grade = field(gradeForm, "Next school grade", child.school_grade || "");
        gradeForm.append(
          button("Promote grade", (b) =>
            run(async () => {
              await request("/api/admin/children/promote-grades", {
                method: "POST",
                body: { children: [{ id: child.id, version: child.safety_version, grade: grade.value }] },
              });
              await openChild(id);
              notice.textContent = "School grade updated.";
            }, b)
          )
        );
        detail.append(gradeForm);
      }
      detail.scrollIntoView({ block: "start", behavior: "auto" });
    }
    async function load() {
      const version = ++generation;
      const data = await request(
        "/api/admin/children/safety-directory?search=" + encodeURIComponent(search.value) + "&offset=" + offset
      );
      if (version !== generation) return;
      list.replaceChildren();
      for (const child of data.children) {
        const row = el("div");
        row.className = "planning-item";
        row.append(
          el("strong", child.child_name),
          el(
            "p",
            "Parent: " +
              child.parent_name +
              " · " +
              (child.room_name || "Room unassigned") +
              " · " +
              (child.allergy_status === "UNKNOWN"
                ? "Allergies not confirmed"
                : child.allergy_status === "NONE"
                  ? "No known allergies"
                  : "Allergies recorded")
          )
        );
        row.append(button("Review safety and collectors", (b) => run(() => openChild(child.id), b)));
        if (supervisor) {
          const selected = el("label", "Select " + child.child_name + " for grade promotion");
          const check = el("input"); check.type = "checkbox"; check.checked = gradeSelection.has(child.id);
          check.onchange = () => {
            if (check.checked) gradeSelection.set(child.id, {id:child.id,name:child.child_name,version:child.safety_version,grade:child.school_grade || ""});
            else gradeSelection.delete(child.id);
            renderGradeSelection();
          };
          selected.prepend(check); row.append(selected);
        }
        list.append(row);
      }
      const pages = el("div");
      pages.className = "planning-toolbar";
      const prev = button("Previous", (b) =>
          run(async () => {
            offset = Math.max(0, offset - 50);
            await load();
          }, b)
        ),
        next = button("Next", (b) =>
          run(async () => {
            offset += 50;
            await load();
          }, b)
        );
      prev.disabled = offset === 0;
      next.disabled = data.children.length < 50;
      pages.append(
        prev,
        el(
          "span",
          `${offset + data.children.length ? offset + 1 : 0}–${offset + data.children.length} of ${data.meta.count}`
        ),
        next
      );
      list.append(pages);
      notice.textContent = data.children.length ? "Children loaded." : "No matching children.";
    }
    controls.onsubmit = (e) => {
      e.preventDefault();
      offset = 0;
      run(load, find);
    };
    await run(load);
    const operations = el("section");
    body.append(operations);
    operations.append(el("h3", "Active children and emergency roster"));
    async function roster() {
      const data = await request("/api/admin/children/emergency-roster");
      operations.querySelector(".roster-content")?.remove();
      const area = el("div");
      area.className = "roster-content";
      area.append(el("p", "Updated " + new Date(data.generatedAt).toLocaleString()));
      for (const c of data.children) {
        const row = el("section");
        row.className = "planning-item";
        row.append(
          el("strong", c.child_name + " · " + (c.room_name || "Room unassigned")),
          el(
            "p",
            "Emergency: " +
              (c.emergency_contact_name || c.parent_name || "Unknown") +
              " · " +
              (c.emergency_contact_phone || c.parent_phone || "No phone recorded")
          ),
          el(
            "p",
            c.allergy_status === "RECORDED"
              ? "ALLERGY: " + c.allergy_notes
              : c.allergy_status === "NONE"
                ? "No known allergies reported"
                : "Allergy information not confirmed"
          ),
          el("p", c.medical_notes || "")
        );
        const room = field(row, "Move to room", c.room_id || "", "select", [
          { value: "", label: "Choose room" },
          ...resources.map((r) => ({ value: r.id, label: r.name })),
        ]);
        row.append(
          button("Move child", (b) =>
            run(async () => {
              await request("/api/admin/children/checkins/" + c.id + "/room", {
                method: "PATCH",
                body: { roomId: room.value },
              });
              await roster();
              notice.textContent = "Room changed.";
            }, b)
          )
        );
        const exception = el("details");
        exception.append(el("summary", "Request supervisor pickup review"));
        const reason = field(exception, "Why a normal pickup cannot be completed", "", "textarea"),
          collector = field(exception, "Collector’s full name"),
          evidence = field(exception, "Identity checks and guardian contact performed", "", "textarea");
        exception.append(
          button("Request review", (b) =>
            run(async () => {
              await request("/api/admin/children/checkins/" + c.id + "/pickup-review", {
                method: "POST",
                body: { reason: reason.value, collectorName: collector.value, identityEvidence: evidence.value },
              });
              notice.textContent =
                "Review requested. Keep the child with the team until a different supervisor approves.";
              await reviews();
            }, b)
          )
        );
        row.append(exception);
        area.append(row);
      }
      if (!data.children.length) area.append(el("p", "No children are currently checked in."));
      operations.append(area);
    }
    operations.append(
      button("Refresh emergency roster", (b) => run(roster, b)),
      button("Print active roster", (b) =>
        run(async () => {
          await roster();
          const dialog = el("dialog");
          dialog.className = "planning-live-order";
          dialog.append(el("h2", "Active children · emergency roster"));
          const copy = operations.querySelector(".roster-content").cloneNode(true);
          copy.querySelectorAll("button,label,details").forEach((n) => n.remove());
          dialog.append(
            copy,
            button("Print", () => window.print()),
            button("Close", () => {
              dialog.close();
              dialog.remove();
            })
          );
          dialog.addEventListener("close", () => dialog.remove(), { once: true });
          document.body.append(dialog);
          registerCleanup?.(() => dialog.remove());
          dialog.showModal();
        }, b)
      )
    );
    await run(roster);
    const reviewArea = el("section");
    body.append(reviewArea);
    async function reviews() {
      const data = await request("/api/admin/children/pickup-reviews");
      reviewArea.replaceChildren();
      reviewArea.append(el("h3", "Pickup reviews"));
      for (const row of data.requests) {
        const item = el("div");
        item.className = "planning-item";
        item.append(
          el("strong", row.child_name + " · collector " + row.collector_name),
          el("p", row.reason),
          el("p", "Identity evidence: " + row.identity_evidence),
          el("p", "Requested by " + row.requested_by_name)
        );
        if (supervisor && profile?.id !== row.requested_by) {
          for (const [approve, label] of [
            [true, "Approve and record release"],
            [false, "Reject pickup"],
          ])
            item.append(
              button(label, (b) =>
                run(async () => {
                  await request("/api/admin/children/pickup-reviews/" + row.id + "/resolve", {
                    method: "POST",
                    body: { approve },
                  });
                  await reviews();
                  await roster();
                  notice.textContent = approve ? "Release recorded." : "Pickup rejected.";
                }, b)
              )
            );
        }
        reviewArea.append(item);
      }
      if (!data.requests.length) reviewArea.append(el("p", "No pending pickup reviews."));
    }
    await run(reviews);
  }
  window.ChurpayChildSafety = { render };
})();
