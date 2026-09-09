/* Shared operational screens. Record text uses textContent; resource URLs are validated by the API. */
(function () {
  "use strict";
  const el = (tag, text, cls) => {
    const node = document.createElement(tag);
    if (text !== undefined) node.textContent = text;
    if (cls) node.className = cls;
    return node;
  };
  function button(label, run) {
    const b = el("button", label, "btn");
    b.type = "button";
    b.addEventListener("click", () => run(b));
    return b;
  }
  function field(form, label, value = "", type = "text", options) {
    const wrap = el("label", label, "planning-field");
    const input = el(type === "textarea" ? "textarea" : type === "select" ? "select" : "input");
    if (type !== "textarea" && type !== "select") input.type = type;
    if (options)
      options.forEach((option) => {
        const o = el("option", option.label);
        o.value = option.value;
        input.append(o);
      });
    input.value = value ?? "";
    wrap.append(input);
    form.append(wrap);
    return input;
  }
  const iso = (value) => (value ? new Date(value).toISOString() : null);
  const local = (value) => {
    if (!value) return "";
    const d = new Date(value);
    return new Date(d - d.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
  };
  function table(root, columns, rows, actions) {
    const t = el("table", undefined, "planning-table"),
      head = el("tr");
    columns.forEach((c) => head.append(el("th", c[0])));
    if (actions) head.append(el("th", "Actions"));
    const thead = el("thead");
    thead.append(head);
    t.append(thead);
    const body = el("tbody");
    rows.forEach((row) => {
      const tr = el("tr");
      columns.forEach((c) => tr.append(el("td", String(c[1](row) ?? "—"))));
      if (actions) {
        const cell = el("td");
        actions(row, cell);
        tr.append(cell);
      }
      body.append(tr);
    });
    t.append(body);
    const scroll = el("div", undefined, "planning-table-scroll");
    scroll.append(t);
    root.append(scroll);
    if (!rows.length) root.append(el("p", "No records yet.", "sub"));
  }
  async function render(root, kind, context) {
    const request = context.request,
      notice = el("p", "Loading…", "sub");
    notice.setAttribute("role", "status");
    root.append(notice);
    root.classList.add("planning-workspace");
    const content = el("div");
    root.append(content);
    const run = async (fn, b) => {
      if (b) b.disabled = true;
      notice.textContent = "Working…";
      try {
        await fn();
        notice.textContent = "Saved.";
      } catch (err) {
        notice.textContent = err.message || "Could not complete this action. Please retry.";
        notice.setAttribute("role", "alert");
      } finally {
        if (b) b.disabled = false;
      }
    };
    const reload = () => {
      root.replaceChildren();
      return render(root, kind, context);
    };
    function editDialog(title, record, build, path, method = "PUT") {
      const dialog = el("dialog", undefined, "planning-live-order");
      dialog.append(el("h2", title));
      const form = el("form");
      dialog.append(form);
      const collect = build(form),
        status = el("p", "", "sub");
      status.setAttribute("role", "status");
      form.append(status);
      const save = el("button", "Save changes", "btn");
      save.type = "submit";
      form.append(
        save,
        button("Cancel", () => {
          dialog.close();
          dialog.remove();
        })
      );
      form.onsubmit = async (event) => {
        event.preventDefault();
        save.disabled = true;
        try {
          await request(path, { method, body: { version: record.version, ...collect() } });
          dialog.close();
          dialog.remove();
          await reload();
        } catch (error) {
          status.textContent = error.message;
          status.setAttribute("role", "alert");
        } finally {
          save.disabled = false;
        }
      };
      document.body.append(dialog);
      context.registerCleanup?.(() => dialog.remove());
      dialog.addEventListener("close", () => dialog.remove(), { once: true });
      dialog.showModal();
    }
    function editSong(song) {
      editDialog(
        "Edit song",
        song,
        (form) => {
          const title = field(form, "Song title", song.title),
            author = field(form, "Author", song.author),
            license = field(form, "Licence / permission reference", song.license_reference),
            arrangements = structuredClone(song.arrangements || []),
            area = el("div");
          form.append(area);
          const draw = () => {
            area.replaceChildren();
            arrangements.forEach((a, index) => {
              const group = el("section", undefined, "planning-item");
              area.append(group);
              const name = field(group, "Arrangement name", a.title),
                key = field(group, "Key", a.key),
                links = field(
                  group,
                  "Rehearsal links · one HTTPS link per line",
                  (a.resources || []).map((x) => x.url).join("\n"),
                  "textarea"
                );
              group.oninput = () =>
                Object.assign(a, {
                  title: name.value,
                  key: key.value,
                  resources: links.value
                    .split("\n")
                    .map((x) => x.trim())
                    .filter(Boolean)
                    .map((url) => ({ url, label: "Rehearsal" })),
                });
              group.append(
                button("Remove arrangement", () => {
                  arrangements.splice(index, 1);
                  draw();
                })
              );
            });
          };
          draw();
          form.append(
            button("Add arrangement", () => {
              arrangements.push({ title: "New arrangement", resources: [] });
              draw();
            })
          );
          return () => ({ title: title.value, author: author.value, licenseReference: license.value, arrangements });
        },
        "/api/admin/planning/songs/" + song.id
      );
    }
    function editTemplate(template) {
      editDialog(
        "Edit service template",
        template,
        (form) => {
          const name = field(form, "Template name", template.name),
            notes = field(form, "Notes", template.notes, "textarea"),
            items = structuredClone(template.items || []);
          items.forEach((item) => {
            const group = el("section", undefined, "planning-item");
            form.append(group);
            const title = field(group, "Item", item.title),
              duration = field(group, "Minutes", Number(item.durationSeconds) / 60, "number");
            group.oninput = () =>
              Object.assign(item, { title: title.value, durationSeconds: Math.round(Number(duration.value) * 60) });
          });
          return () => ({ name: name.value, notes: notes.value, items });
        },
        "/api/admin/planning/templates/" + template.id
      );
    }
    function memberPicker(form, label) {
      const search = field(form, label),
        select = field(form, "Choose a person", "", "select", []);
      const find = button("Find people", (b) =>
        run(async () => {
          const result = await request(
            "/api/admin/church-life/member-profiles?limit=50&search=" + encodeURIComponent(search.value)
          );
          select.replaceChildren();
          (result.profiles || []).forEach((row) => {
            const o = el("option", row.fullName + " · " + (row.memberId || row.email || ""));
            o.value = row.memberPk;
            select.append(o);
          });
          if (!result.profiles?.length) notice.textContent = "No matches. Try a different name, ID or contact detail.";
        }, b)
      );
      form.append(find);
      return select;
    }
    try {
      if (kind === "plans") {
        const catalog = await request("/api/admin/planning/catalog");
        const toolbar = el("div", undefined, "planning-toolbar");
        content.append(toolbar);
        const choose = field(toolbar, "Service", "", "select", [
          { label: "Choose a service", value: "" },
          ...catalog.services.map((s) => ({
            label: String(s.service_date).slice(0, 10) + " · " + s.service_name,
            value: s.id,
          })),
        ]);
        const editor = el("div");
        content.append(editor);
        choose.onchange = () =>
          run(async () => {
            editor.replaceChildren();
            if (!choose.value) return;
            const data = await request("/api/admin/planning/services/" + choose.value);
            let plan = data.plan;
            let items = structuredClone(plan.items || []);
            const meta = el("div", undefined, "planning-toolbar");
            editor.append(meta);
            const rehearsal = field(meta, "Rehearsal", local(plan.rehearsal_at), "datetime-local"),
              notes = field(meta, "Plan notes", plan.notes || "", "textarea");
            const itemsArea = el("div");
            editor.append(itemsArea);
            function draw() {
              itemsArea.replaceChildren();
              let elapsed = 0;
              items.forEach((item, index) => {
                const row = el("section", undefined, "planning-item");
                const mins = Math.floor(elapsed / 60),
                  secs = elapsed % 60;
                row.append(
                  el("h4", `${index + 1}. ${mins}:${String(secs).padStart(2, "0")} · ${item.title || "New item"}`)
                );
                elapsed += Number(item.durationSeconds || 0);
                const fields = el("div", undefined, "planning-toolbar");
                row.append(fields);
                const title = field(fields, "Item", item.title),
                  duration = field(fields, "Minutes", Number(item.durationSeconds || 300) / 60, "number"),
                  kindField = field(
                    fields,
                    "Type",
                    item.kind || "OTHER",
                    "select",
                    ["SONG", "READING", "PRAYER", "MESSAGE", "OTHER"].map((v) => ({ label: v.toLowerCase(), value: v }))
                  ),
                  leader = field(fields, "Leader", item.leader || ""),
                  key = field(fields, "Musical key", item.key || "");
                const song = field(fields, "Song library", item.songId || "", "select", [
                  { label: "No song", value: "" },
                  ...catalog.songs.map((s) => ({ label: s.title, value: s.id })),
                ]);
                const arrangement = field(fields, "Arrangement", item.arrangement || ""),
                  resource = field(
                    fields,
                    "Rehearsal links · one HTTPS link per line",
                    (item.resources || []).map((x) => x.url).join("\n"),
                    "textarea"
                  ),
                  itemNotes = field(fields, "Notes", item.notes || "", "textarea");
                const capture = () =>
                  Object.assign(item, {
                    title: title.value,
                    durationSeconds: Math.round(Number(duration.value) * 60),
                    kind: kindField.value,
                    leader: leader.value,
                    key: key.value,
                    songId: song.value || null,
                    arrangement: arrangement.value,
                    notes: itemNotes.value,
                    resources: resource.value
                      .split("\n")
                      .map((x) => x.trim())
                      .filter(Boolean)
                      .map((url) => ({ label: "Rehearsal resource", url })),
                  });
                fields.addEventListener("input", capture);
                fields.addEventListener("change", capture);
                song.addEventListener("change", () => {
                  const selected = catalog.songs.find((s) => s.id === song.value);
                  if (selected) {
                    const first = selected.arrangements?.[0] || {};
                    Object.assign(item, {
                      title: selected.title,
                      kind: "SONG",
                      key: first.key || "",
                      arrangement: first.title || "",
                      resources: first.resources || [],
                    });
                    draw();
                  }
                });
                const controls = el("div", undefined, "planning-toolbar");
                controls.append(
                  button("Move up", () => {
                    if (index) {
                      [items[index - 1], items[index]] = [items[index], items[index - 1]];
                      draw();
                    }
                  }),
                  button("Move down", () => {
                    if (index < items.length - 1) {
                      [items[index + 1], items[index]] = [items[index], items[index + 1]];
                      draw();
                    }
                  }),
                  button("Remove item", () => {
                    items.splice(index, 1);
                    draw();
                  })
                );
                row.append(controls);
                itemsArea.append(row);
              });
              itemsArea.append(el("p", `Planned duration: ${Math.round(elapsed / 60)} minutes`, "sub"));
            }
            draw();
            const actions = el("div", undefined, "planning-toolbar");
            editor.append(actions);
            actions.append(
              button("Add service item", () => {
                items.push({ title: "", durationSeconds: 300, kind: "OTHER", resources: [] });
                draw();
              }),
              button("Save plan", (b) =>
                run(async () => {
                  const saved = await request("/api/admin/planning/services/" + choose.value, {
                    method: "PUT",
                    body: { version: plan.version, items, rehearsalAt: iso(rehearsal.value), notes: notes.value },
                  });
                  plan = saved.plan;
                }, b)
              ),
              button("Running order", () => {
                const view = el("dialog", undefined, "planning-live-order");
                view.append(el("h2", data.service.service_name));
                let elapsed = 0;
                items.forEach((item, index) => {
                  const row = el("div", undefined, "planning-running-item");
                  row.append(
                    el("strong", `${Math.floor(elapsed / 60)} min · ${item.title}`),
                    el("p", [item.leader, item.key, item.arrangement].filter(Boolean).join(" · ")),
                    el("p", item.notes || "")
                  );
                  elapsed += Number(item.durationSeconds || 0);
                  row.append(
                    button("Mark current", () => {
                      view.querySelectorAll(".is-current").forEach((x) => x.classList.remove("is-current"));
                      row.classList.add("is-current");
                    })
                  );
                  (item.resources || []).forEach((resource) => {
                    if (!String(resource.url).startsWith("https://")) return;
                    const link = el("a", resource.label || "Resource");
                    link.href = resource.url;
                    link.target = "_blank";
                    link.rel = "noopener noreferrer";
                    row.append(link);
                  });
                  view.append(row);
                });
                view.append(
                  button("Print", () => window.print()),
                  button("Close", () => {
                    view.close();
                    view.remove();
                  })
                );
                document.body.append(view);
                context.registerCleanup?.(() => view.remove());
                view.showModal();
              })
            );
            const templates = el("div", undefined, "planning-toolbar");
            editor.append(templates);
            const template = field(templates, "Template", "", "select", [
              { label: "Choose a template", value: "" },
              ...catalog.templates.map((x) => ({ label: x.name, value: x.id })),
            ]);
            templates.append(
              button("Append template items", () => {
                const selected = catalog.templates.find((x) => x.id === template.value);
                if (selected) {
                  items.push(...structuredClone(selected.items));
                  draw();
                }
              })
            );
            const name = field(templates, "Save these items as a template");
            templates.append(
              button("Save template", (b) =>
                run(async () => {
                  await request("/api/admin/planning/templates", {
                    method: "POST",
                    body: { name: name.value, items, notes: notes.value },
                  });
                  name.value = "";
                }, b)
              )
            );
          });
        content.append(el("h3", "Song library"));
        table(
          content,
          [
            ["Song", (x) => x.title],
            ["Author", (x) => x.author],
            ["Arrangements", (x) => (x.arrangements || []).map((a) => a.title + " " + a.key).join(", ")],
          ],
          catalog.songs,
          (song, cell) => cell.append(button("Edit song", () => editSong(song)))
        );
        content.append(el("h3", "Service templates"));
        table(
          content,
          [
            ["Name", (x) => x.name],
            ["Items", (x) => x.items.length],
          ],
          catalog.templates,
          (template, cell) => cell.append(button("Edit template", () => editTemplate(template)))
        );
        const songForm = el("form", undefined, "planning-toolbar");
        const title = field(songForm, "Song title"),
          author = field(songForm, "Author"),
          arrangement = field(songForm, "Arrangement name", "Standard"),
          key = field(songForm, "Key"),
          links = field(songForm, "Rehearsal links · one HTTPS link per line", "", "textarea"),
          license = field(songForm, "Licence / permission reference");
        const save = el("button", "Add song", "btn");
        save.type = "submit";
        songForm.append(save);
        songForm.onsubmit = (e) => {
          e.preventDefault();
          run(async () => {
            await request("/api/admin/planning/songs", {
              method: "POST",
              body: {
                title: title.value,
                author: author.value,
                licenseReference: license.value,
                arrangements: [
                  {
                    title: arrangement.value,
                    key: key.value,
                    resources: links.value
                      .split("\n")
                      .map((x) => x.trim())
                      .filter(Boolean)
                      .map((url) => ({ url, label: "Rehearsal" })),
                  },
                ],
              },
            });
            await reload();
          }, save);
        };
        content.append(songForm);
      } else if (kind === "volunteers") {
        const data = await request("/api/admin/planning/volunteers");
        content.append(el("h3", "Serving schedules"));
        const scheduleSearch = field(content, "Find a schedule or ministry"),
          scheduleArea = el("div");
        let scheduleOffset = 0;
        async function schedules() {
          const page = await request(
            "/api/admin/planning/schedules?offset=" +
              scheduleOffset +
              "&search=" +
              encodeURIComponent(scheduleSearch.value)
          );
          scheduleArea.replaceChildren();
          table(
            scheduleArea,
            [
              ["Schedule", (x) => x.title],
              ["Ministry", (x) => x.ministry_name],
              ["Date", (x) => x.schedule_date],
              ["Status", (x) => x.status],
            ],
            page.schedules,
            (row, cell) => {
              if (!["admin", "pastor", "super"].includes(context.profile?.role)) return;
              cell.append(
                button("Edit schedule", (b) =>
                  run(async () => {
                    const catalog = await request("/api/admin/planning/catalog");
                    editDialog(
                      "Edit serving schedule",
                      row,
                      (form) => {
                        const title = field(form, "Title", row.title),
                          day = field(form, "Date", row.schedule_date, "date"),
                          status = field(
                            form,
                            "Status",
                            row.status,
                            "select",
                            ["DRAFT", "PUBLISHED", "CLOSED"].map((value) => ({ value, label: value.toLowerCase() }))
                          );
                        const options = [
                          { value: "", label: "No linked service" },
                          ...catalog.services.map((service) => ({
                            value: service.id,
                            label: service.service_name + " · " + String(service.service_date).slice(0, 10),
                          })),
                        ];
                        if (row.service_id && !options.some((option) => option.value === row.service_id))
                          options.push({ value: row.service_id, label: "Current linked service" });
                        const service = field(form, "Linked service", row.service_id || "", "select", options),
                          notes = field(form, "Notes", row.notes, "textarea");
                        form.append(
                          el(
                            "p",
                            "Closing removes this schedule from active serving lists. Assigned volunteers receive an in-app notice when the date, linked service or status changes."
                          )
                        );
                        return () => ({
                          title: title.value,
                          scheduleDate: day.value,
                          status: status.value,
                          serviceId: service.value || null,
                          notes: notes.value,
                        });
                      },
                      "/api/admin/planning/schedules/" + row.id
                    );
                  }, b)
                )
              );
            }
          );
          const previous = button("Previous schedules", (b) =>
              run(async () => {
                scheduleOffset = Math.max(0, scheduleOffset - 50);
                await schedules();
              }, b)
            ),
            next = button("Next schedules", (b) =>
              run(async () => {
                scheduleOffset += 50;
                await schedules();
              }, b)
            );
          previous.disabled = scheduleOffset === 0;
          next.disabled = scheduleOffset + page.schedules.length >= page.meta.count;
          scheduleArea.append(previous, el("span", " " + page.meta.count + " schedules "), next);
        }
        content.append(
          button("Search schedules", (b) =>
            run(async () => {
              scheduleOffset = 0;
              await schedules();
            }, b)
          ),
          scheduleArea
        );
        await schedules();
        content.append(el("h3", "Scheduling conflicts"));
        table(
          content,
          [
            ["Person", (x) => x.full_name],
            ["Assignment", (x) => x.title],
            ["Conflict", (x) => x.detail],
          ],
          data.conflicts
        );
        content.append(el("h3", "Replacement requests"));
        for (const row of data.requests) {
          const form = el("form", undefined, "planning-item");
          form.append(el("h4", row.full_name + " · " + row.title), el("p", row.reason));
          const member = memberPicker(form, "Find a replacement");
          const save = el("button", "Assign replacement", "btn");
          save.type = "submit";
          form.append(save);
          form.onsubmit = (e) => {
            e.preventDefault();
            run(async () => {
              await request("/api/admin/planning/replacements/" + row.id + "/resolve", {
                method: "POST",
                body: { memberPk: member.value },
              });
              await reload();
            }, save);
          };
          content.append(form);
        }
        if (!data.requests.length) content.append(el("p", "No open replacement requests.", "sub"));
        content.append(el("h3", "Volunteer availability"));
        table(
          content,
          [
            ["Person", (x) => x.full_name],
            ["From", (x) => new Date(x.starts_at).toLocaleString()],
            ["To", (x) => new Date(x.ends_at).toLocaleString()],
            ["Reason", (x) => x.reason],
          ],
          data.blockouts
        );
      } else if (kind === "resources") {
        const data = await request("/api/admin/planning/resources");
        content.append(el("h3", "Rooms and equipment"));
        table(
          content,
          [
            ["Name", (x) => x.name],
            ["Type", (x) => x.kind],
            ["Capacity", (x) => x.capacity],
            ["Approval", (x) => (x.approval_required ? "Required" : "Automatic")],
          ],
          data.resources,
          (resource, cell) =>
            cell.append(
              button("Edit resource", () =>
                editDialog(
                  "Edit resource",
                  resource,
                  (form) => {
                    const name = field(form, "Name", resource.name),
                      capacity = field(form, "Capacity", resource.capacity, "number"),
                      active = field(form, "Availability", resource.active ? "true" : "false", "select", [
                        { label: "Available", value: "true" },
                        { label: "Closed", value: "false" },
                      ]),
                      approval = field(form, "Approval", resource.approval_required ? "true" : "false", "select", [
                        { label: "Another staff member must approve", value: "true" },
                        { label: "Automatic approval", value: "false" },
                      ]);
                    return () => ({
                      name: name.value,
                      capacity: capacity.value,
                      active: active.value === "true",
                      approvalRequired: approval.value === "true",
                    });
                  },
                  "/api/admin/planning/resources/" + resource.id,
                  "PATCH"
                )
              )
            )
        );
        const form = el("form", undefined, "planning-toolbar");
        const name = field(form, "Resource name"),
          type = field(form, "Type", "ROOM", "select", [
            { label: "Room", value: "ROOM" },
            { label: "Equipment", value: "EQUIPMENT" },
          ]),
          capacity = field(form, "Capacity · optional", "", "number");
        const save = el("button", "Add resource", "btn");
        save.type = "submit";
        form.append(save);
        form.onsubmit = (e) => {
          e.preventDefault();
          run(async () => {
            await request("/api/admin/planning/resources", {
              method: "POST",
              body: { name: name.value, kind: type.value, capacity: capacity.value || null },
            });
            await reload();
          }, save);
        };
        content.append(form);
        content.append(el("h3", "Bookings"));
        table(
          content,
          [
            ["Title", (x) => x.title],
            ["Resource", (x) => x.resource_name],
            ["From", (x) => new Date(x.starts_at).toLocaleString()],
            ["To", (x) => new Date(x.ends_at).toLocaleString()],
            ["Status", (x) => x.status],
          ],
          data.bookings,
          (row, cell) => {
            if (["PENDING", "APPROVED"].includes(row.status))
              cell.append(
                button("Reschedule", () =>
                  editDialog(
                    "Reschedule booking",
                    row,
                    (form) => {
                      const title = field(form, "Title", row.title),
                        start = field(form, "Start", local(row.starts_at), "datetime-local"),
                        end = field(form, "End", local(row.ends_at), "datetime-local"),
                        notes = field(form, "Notes", row.notes, "textarea");
                      form.append(el("p", "Changing this booking starts approval again."));
                      return () => ({
                        title: title.value,
                        startsAt: iso(start.value),
                        endsAt: iso(end.value),
                        notes: notes.value,
                      });
                    },
                    "/api/admin/planning/bookings/" + row.id
                  )
                )
              );
            for (const status of row.status === "PENDING"
              ? ["APPROVED", "REJECTED", "CANCELLED"]
              : row.status === "APPROVED"
                ? ["CANCELLED"]
                : []) {
              cell.append(
                button(status.toLowerCase(), (b) =>
                  run(async () => {
                    await request("/api/admin/planning/bookings/" + row.id, {
                      method: "PATCH",
                      body: { status, version: row.version },
                    });
                    await reload();
                  }, b)
                )
              );
            }
          }
        );
        const booking = el("form", undefined, "planning-toolbar");
        const title = field(booking, "Booking title"),
          resource = field(
            booking,
            "Resource",
            "",
            "select",
            data.resources.filter((x) => x.active).map((x) => ({ label: x.name, value: x.id }))
          ),
          start = field(booking, "Start", "", "datetime-local"),
          end = field(booking, "End", "", "datetime-local"),
          notes = field(booking, "Notes", "", "textarea");
        const reserve = el("button", "Request booking", "btn");
        reserve.type = "submit";
        booking.append(reserve);
        booking.onsubmit = (e) => {
          e.preventDefault();
          run(async () => {
            await request("/api/admin/planning/bookings", {
              method: "POST",
              body: {
                title: title.value,
                resourceId: resource.value,
                startsAt: iso(start.value),
                endsAt: iso(end.value),
                notes: notes.value,
              },
            });
            await reload();
          }, reserve);
        };
        content.append(booking);
      }
      notice.textContent = "";
    } catch (err) {
      notice.textContent = err.message || "Could not load this workspace.";
      notice.setAttribute("role", "alert");
      content.append(button("Retry", reload));
    }
  }
  window.ChurpayPlanning = { render };
})();
