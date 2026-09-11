(function () {
  const el = (tag, text) => {
    const n = document.createElement(tag);
    if (text !== undefined) n.textContent = text;
    return n;
  };
  window.ChurpayEventHouseholds = {
    render(root, { request }) {
      root.classList.add("planning-workspace");
      let offset = 0,
        search = "",
        bookingOffset = 0;
      const notice = el("p"),
        list = el("div"),
        detail = el("section");
      notice.setAttribute("role", "status");
      root.append(
        el("h3", "Household registration and waitlist"),
        el(
          "p",
          "Enable household registration for a free event. Confirm waiting households in order when enough places are available for everyone."
        ),
        notice,
        list,
        detail
      );
      const button = (text, fn) => {
        const b = el("button", text);
        b.type = "button";
        b.className = "btn ghost";
        b.onclick = async () => {
          b.disabled = true;
          notice.textContent = "";
          try {
            await fn();
          } catch (e) {
            notice.textContent = e.message;
          } finally {
            b.disabled = false;
          }
        };
        return b;
      };
      const field = (area, label, value, type = "text") => {
        const l = el("label", label),
          n = el(type === "textarea" ? "textarea" : "input");
        l.className = type === "checkbox" ? "event-household-check" : "planning-field";
        if (type !== "textarea") n.type = type;
        if (type === "checkbox") n.checked = !!value;
        else n.value = value;
        l.append(n);
        area.append(l);
        return n;
      };
      function paging(area, start, count, total, change, label) {
        const p = button("Previous " + label, () => change(Math.max(0, start - 50))),
          n = button("Next " + label, () => change(start + 50));
        p.disabled = start === 0;
        n.disabled = start + count >= total;
        area.append(p, el("span", " " + total + " " + label + " "), n);
      }
      async function load() {
        const data = await request(
          "/api/admin/event-households?offset=" + offset + "&search=" + encodeURIComponent(search)
        );
        if (!root.isConnected) return;
        list.replaceChildren();
        const f = el("form"),
          input = field(f, "Find event", search, "search"),
          go = el("button", "Search");
        go.className = "btn";
        f.append(go);
        f.onsubmit = (e) => {
          e.preventDefault();
          search = input.value;
          offset = 0;
          load().catch((e) => (notice.textContent = e.message));
        };
        f.className = "planning-toolbar";
        list.append(f);
        const table = el("table");
        table.className = "planning-table";
        const head = el("tr");
        ["Event", "Registration", "Action"].forEach((x) => head.append(el("th", x)));
        table.append(head);
        for (const event of data.events) {
          const row = el("tr"),
            action = el("td");
          action.append(
            button("Manage " + event.title, () => {
              bookingOffset = 0;
              return open(event.id);
            })
          );
          row.append(
            el("td", event.title),
            el("td", event.household_registration_enabled ? "Household" : "Standard"),
            action
          );
          table.append(row);
        }
        const scroll = el("div");
        scroll.className = "planning-table-scroll";
        scroll.append(table);
        list.append(scroll);
        paging(
          list,
          offset,
          data.events.length,
          data.total,
          (next) => {
            offset = next;
            return load();
          },
          "events"
        );
      }
      async function open(id) {
        const path = "/api/admin/event-households/" + id;
        const data = await request(path + "?offset=" + bookingOffset);
        if (!root.isConnected) return;
        detail.replaceChildren();
        detail.append(el("h4", data.event.title));
        const f = el("form");
        f.className = "event-household-form";
        const enabled = field(f, "Enable household registration", data.options.enabled, "checkbox");
        const waitlist = field(f, "Allow waiting households", data.options.waitlistEnabled, "checkbox");
        const consent = field(
          f,
          "Information and consent shown before registration",
          data.options.consentText,
          "textarea"
        );
        consent.maxLength = 6000;
        consent.rows = 5;
        const save = el("button", "Save registration options");
        save.className = "btn";
        f.append(
          save,
          button("Cancel changes", () => open(id))
        );
        f.onsubmit = async (e) => {
          e.preventDefault();
          save.disabled = true;
          try {
            await request(path + "/options", {
              method: "PUT",
              body: {
                version: data.options.version,
                enabled: enabled.checked,
                waitlistEnabled: waitlist.checked,
                consentText: consent.value,
              },
            });
            await open(id);
            await load();
            notice.textContent = "Registration options saved.";
          } catch (e) {
            notice.textContent = e.message;
          } finally {
            save.disabled = false;
          }
        };
        detail.append(
          f,
          el("p", data.available === null ? "No capacity limit set." : data.available + " places currently available."),
          button("Refresh bookings", () => open(id))
        );
        const table = el("table");
        table.className = "planning-table";
        const head = el("tr");
        ["Owner and attendees", "Status", "Review", "Actions"].forEach((x) => head.append(el("th", x)));
        table.append(head);
        for (const b of data.bookings) {
          const row = el("tr"),
            actions = el("td");
          if (b.status === "WAITLISTED")
            actions.append(
              button("Confirm household", async () => {
                await request(path + "/bookings/" + b.id + "/confirm", {
                  method: "POST",
                  body: { version: b.version },
                });
                await open(id);
                notice.textContent = "All household places confirmed. The owner has an in-app notification.";
              })
            );
          actions.append(
            button("Cancel household", async () => {
              await request(path + "/bookings/" + b.id + "/cancel", { method: "POST", body: { version: b.version } });
              await open(id);
              notice.textContent = "Household booking cancelled.";
            })
          );
          row.append(
            el("td", b.ownerName + " · " + b.attendees.map((x) => x.name).join(", ")),
            el("td", b.status === "WAITLISTED" ? "Waiting" : "Confirmed"),
            el(
              "td",
              b.status === "WAITLISTED" && b.consentVersion !== data.options.version
                ? "Owner must review updated information"
                : "Recorded"
            ),
            actions
          );
          table.append(row);
        }
        const scroll = el("div");
        scroll.className = "planning-table-scroll";
        scroll.append(table);
        detail.append(scroll);
        paging(
          detail,
          bookingOffset,
          data.bookings.length,
          data.total,
          (next) => {
            bookingOffset = next;
            return open(id);
          },
          "bookings"
        );
      }
      load().catch((e) => (notice.textContent = e.message));
    },
  };
})();
