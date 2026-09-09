(function () {
  const node = (tag, text) => {
    const n = document.createElement(tag);
    if (text !== undefined) n.textContent = text;
    return n;
  };
  window.ChurpayEventRefunds = {
    render(root, { request }) {
      root.classList.add("planning-workspace");
      let offset = 0;
      const title = node("h3", "Event ticket refunds"),
        notice = node("p"),
        list = node("div");
      root.append(
        title,
        node(
          "p",
          "Queued requests can resume safely. Submitted refunds await provider confirmation. Submitting or review-needed requests must be reconciled with the original provider before any further refund."
        ),
        notice,
        list
      );
      const button = (label, fn) => {
        const b = node("button", label);
        b.type = "button";
        b.className = "btn ghost";
        b.onclick = async () => {
          b.disabled = true;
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
      async function load() {
        notice.textContent = "Loading refund requests…";
        const data = await request("/api/admin/event-refund-requests?offset=" + offset);
        if (!root.isConnected) return;
        list.replaceChildren();
        const table = node("table");
        table.className = "planning-table";
        const head = node("tr");
        for (const label of ["Event", "Person", "Amount", "Status", "Provider reference", "Action"])
          head.append(node("th", label));
        table.append(head);
        for (const row of data.requests) {
          const tr = node("tr");
          for (const value of [
            row.title,
            row.full_name || "Former member",
            "R " + Number(row.amount).toFixed(2),
            row.status.replaceAll("_", " ").toLowerCase(),
            row.provider_reference || "—",
          ])
            tr.append(node("td", value));
          const action = node("td");
          if (row.status === "REQUESTED")
            action.append(
              button("Resume queued refund", async () => {
                await request("/api/admin/event-refund-requests/" + row.id + "/resume", { method: "POST", body: {} });
                await load();
              })
            );
          tr.append(action);
          table.append(tr);
        }
        const scroll = node("div");
        scroll.className = "planning-table-scroll";
        scroll.append(table);
        list.append(scroll);
        if (!data.requests.length) list.append(node("p", "No refund requests on this page."));
        const previous = button("Previous refunds", async () => {
          offset = Math.max(0, offset - 50);
          await load();
        });
        previous.disabled = offset === 0;
        const next = button("Next refunds", async () => {
          offset += 50;
          await load();
        });
        next.disabled = offset + data.requests.length >= data.total;
        list.append(previous, node("span", " " + data.total + " refund requests "), next);
        notice.textContent = "";
      }
      root.append(button("Refresh refund requests", load));
      load().catch((e) => {
        notice.textContent = e.message;
      });
    },
  };
})();
