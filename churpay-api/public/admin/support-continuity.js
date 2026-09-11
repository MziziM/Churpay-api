(function () {
  const el = (tag, text) => {
    const node = document.createElement(tag);
    if (text !== undefined) node.textContent = text;
    return node;
  };
  function field(parent, label, value = "", type = "text", options = []) {
    const labelNode = el("label", label);
    labelNode.className = "planning-field";
    const input = el(type === "textarea" ? "textarea" : type === "select" ? "select" : "input");
    if (!["textarea", "select"].includes(type)) input.type = type;
    options.forEach((o) => {
      const option = el("option", o.label);
      option.value = o.value;
      input.append(option);
    });
    input.value = value ?? "";
    labelNode.append(input);
    parent.append(labelNode);
    return input;
  }
  async function render(root, kind, { request, profile }) {
    root.classList.add("planning-workspace");
    const notice = el("p", "Loading…"),
      content = el("div");
    notice.setAttribute("role", "status");
    root.append(notice, content);
    const run = async (fn, b) => {
      if (b) b.disabled = true;
      try {
        notice.textContent = "Working…";
        await fn();
      } catch (error) {
        notice.textContent = error.message;
        notice.setAttribute("role", "alert");
      } finally {
        if (b) b.disabled = false;
      }
    };
    const button = (label, fn) => {
      const b = el("button", label);
      b.type = "button";
      b.className = "btn";
      b.onclick = () => run(fn, b);
      return b;
    };
    if (kind === "support") {
      const create = el("form");
      create.className = "planning-toolbar";
      const subject = field(create, "Subject"),
        description = field(create, "What happened? Include the affected task and reference.", "", "textarea"),
        priority = field(
          create,
          "Priority",
          "NORMAL",
          "select",
          ["LOW", "NORMAL", "HIGH", "URGENT"].map((value) => ({ value, label: value.toLowerCase() }))
        );
      create.append(
        button("Create support request", async () => {
          const data = await request("/api/admin/support", {
            method: "POST",
            body: { subject: subject.value, body: description.value, priority: priority.value },
          });
          subject.value = "";
          description.value = "";
          await load();
          await open(data.ticket.id);
          notice.textContent = "Support request created. Reference: " + data.ticket.id;
        })
      );
      create.onsubmit = (e) => e.preventDefault();
      content.append(create);
      content.append(
        el(
          "p",
          "Requests appear in the Churpay support queue. Use your agreed incident contact for an urgent Sunday issue; response hours are recorded in the activation checklist."
        )
      );
      const filter = el("div");
      filter.className = "planning-toolbar";
      const state = field(filter, "Status", "", "select", [
        { value: "", label: "All requests" },
        ...["OPEN", "PENDING", "RESOLVED", "CLOSED"].map((value) => ({ value, label: value.toLowerCase() })),
      ]);
      content.append(filter);
      const list = el("div"),
        detail = el("div");
      content.append(list, detail);
      let offset = 0;
      state.onchange = () => {
        offset = 0;
        run(load);
      };
      async function load() {
        const data = await request("/api/admin/support?offset=" + offset + "&status=" + state.value);
        list.replaceChildren();
        for (const t of data.tickets) {
          const row = el("section");
          row.className = "planning-item";
          row.append(
            el("strong", t.subject),
            el(
              "p",
              t.status.toLowerCase() +
                " · " +
                t.priority.toLowerCase() +
                " · updated " +
                new Date(t.updated_at).toLocaleString()
            ),
            button("Open request", () => open(t.id))
          );
          list.append(row);
        }
        const nav = el("div");
        nav.className = "planning-toolbar";
        const prev = button("Previous", async () => {
            offset = Math.max(0, offset - 50);
            await load();
          }),
          next = button("Next", async () => {
            offset += 50;
            await load();
          });
        prev.disabled = offset === 0;
        next.disabled = offset + data.tickets.length >= data.meta.count;
        nav.append(prev, el("span", data.meta.count + " requests"), next);
        list.append(nav);
        notice.textContent = "Support requests loaded.";
      }
      async function open(id) {
        const data = await request("/api/admin/support/" + id);
        detail.replaceChildren();
        detail.append(el("h3", data.ticket.subject), el("p", "Reference: " + id));
        for (const update of data.updates) {
          const row = el("section");
          row.className = "planning-item";
          row.append(
            el("strong", update.author + " · " + new Date(update.created_at).toLocaleString()),
            el("p", update.body)
          );
          detail.append(row);
        }
        const form = el("div");
        form.className = "planning-toolbar";
        const message = field(form, "Update or reason for escalation", "", "textarea");
        for (const [action, label] of [
          ["UPDATE", "Add update"],
          ["ESCALATE", "Escalate request"],
          [
            data.ticket.status === "CLOSED" || data.ticket.status === "RESOLVED" ? "REOPEN" : "CLOSE",
            data.ticket.status === "CLOSED" || data.ticket.status === "RESOLVED" ? "Reopen request" : "Close request",
          ],
        ])
          form.append(
            button(label, async () => {
              await request("/api/admin/support/" + id, {
                method: "PATCH",
                body: { version: data.ticket.version, action, message: message.value },
              });
              await load();
              await open(id);
              notice.textContent = "Request updated.";
            })
          );
        detail.append(form);
      }
      await run(load);
      content.append(button("Refresh requests", load));
    } else {
      const data = await request("/api/admin/activation");
      content.append(
        el(
          "p",
          "Record evidence and an accountable person for each readiness check. These reviews do not activate payments or certify production capacity."
        )
      );
      const link = el("a", "Open role training and rehearsal guide");
      link.href = "/admin/readiness-training.html";
      link.target = "_blank";
      link.rel = "noopener";
      content.append(link);
      for (const item of data.items) {
        const row = el("section");
        row.className = "planning-item";
        const review = data.reviews.find((x) => x.item_key === item.key);
        row.append(
          el("h3", item.title),
          el("p", item.detail),
          el(
            "p",
            review
              ? "Recorded by " +
                  (review.owner_name || "assigned owner") +
                  " · " +
                  new Date(review.reviewed_at).toLocaleString()
              : "Evidence not yet recorded"
          )
        );
        const form = el("div");
        form.className = "planning-toolbar";
        const query = field(form, "Find accountable person"),
          owner = field(form, "Accountable person", review?.owner_member_id || profile?.id, "select", [
            { value: review?.owner_member_id || profile?.id, label: review?.owner_name || profile?.fullName || "Me" },
          ]);
        form.append(
          button("Find people", async () => {
            const result = await request(
              "/api/admin/church-life/member-profiles?limit=50&search=" + encodeURIComponent(query.value)
            );
            owner.replaceChildren();
            for (const person of result.profiles || []) {
              const option = el("option", person.fullName);
              option.value = person.memberPk;
              owner.append(option);
            }
            notice.textContent = (result.profiles || []).length + " matching people.";
          })
        );
        const evidence = field(form, "Evidence, date and reference", review?.evidence || "", "textarea");
        let version = review?.version || 0;
        form.append(
          button("Save review evidence", async () => {
            const saved = await request("/api/admin/activation/" + item.key, {
              method: "PUT",
              body: { version, ownerMemberId: owner.value, evidence: evidence.value },
            });
            version = saved.review.version;
            notice.textContent = item.title + ": review saved.";
          })
        );
        row.append(form);
        content.append(row);
      }
      notice.textContent = data.reviews.length + " of " + data.items.length + " reviews recorded.";
    }
  }
  window.ChurpaySupportContinuity = {
    render: (...args) =>
      render(...args).catch((error) => {
        const root = args[0],
          message = el("p", error.message);
        message.setAttribute("role", "alert");
        root.append(message);
      }),
  };
})();
