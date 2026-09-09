(function () {
  const el = (tag, text) => {
    const n = document.createElement(tag);
    if (text !== undefined) n.textContent = text;
    return n;
  };
  async function render(root, { request }) {
    root.classList.add("planning-workspace");
    const notice = el("p", "Loading groups…"),
      list = el("div"),
      detail = el("div");
    notice.setAttribute("role", "status");
    root.append(notice, list, detail);
    const run = async (fn, b) => {
      if (b) b.disabled = true;
      try {
        await fn();
      } catch (e) {
        notice.textContent = e.message;
      } finally {
        if (b) b.disabled = false;
      }
    };
    const button = (label, fn) => {
      const b = el("button", label);
      b.className = "btn";
      b.type = "button";
      b.onclick = () => run(() => fn(b), b);
      return b;
    };
    async function load() {
      const data = await request("/api/church-life/group-workspace");
      list.replaceChildren();
      for (const group of data.groups) {
        const row = el("div");
        row.className = "planning-item";
        row.append(
          el("strong", group.name),
          el("p", group.description || ""),
          button("Open group", () => open(group.id))
        );
        list.append(row);
      }
      notice.textContent = data.groups.length + " groups.";
    }
    async function open(id, offset = 0) {
      const data = await request("/api/church-life/group-workspace/" + id + "?offset=" + offset);
      detail.replaceChildren();
      detail.append(el("h3", data.group.name));
      if (data.group.manages) {
        detail.append(
          button(data.group.discoverable ? "Hide from discovery" : "Show in group discovery", async () => {
            await request("/api/church-life/group-workspace/" + id, {
              method: "PATCH",
              body: { version: data.group.version, discoverable: !data.group.discoverable },
            });
            await open(id);
          })
        );
        for (const row of data.requests) {
          const div = el("div");
          div.className = "planning-item";
          div.append(el("strong", row.full_name), el("p", row.message || ""));
          for (const approve of [true, false])
            div.append(
              button(approve ? "Approve join request" : "Decline join request", async () => {
                await request("/api/church-life/group-workspace/" + id + "/requests/" + row.id, {
                  method: "POST",
                  body: { approve },
                });
                await open(id);
              })
            );
          detail.append(div);
        }
      }
      const form = el("form");
      form.className = "planning-toolbar";
      const messageLabel = el("label", "Message to the group");
      messageLabel.className = "planning-field";
      const message = el("textarea");
      messageLabel.append(message);
      const resourceLabel = el("label", "Shared resource · HTTPS link, optional");
      resourceLabel.className = "planning-field";
      const resource = el("input");
      resource.type = "url";
      resourceLabel.append(resource);
      form.append(
        messageLabel,
        resourceLabel,
        button("Post to group", async () => {
          await request("/api/church-life/group-workspace/" + id + "/posts", {
            method: "POST",
            body: { message: message.value, resourceUrl: resource.value || undefined },
          });
          await open(id);
        })
      );
      detail.append(form);
      for (const post of data.posts) {
        const row = el("section");
        row.className = "planning-item";
        row.append(
          el("strong", post.author || "Former member"),
          el("p", post.message),
          el("small", new Date(post.created_at).toLocaleString())
        );
        if (post.resource_url?.startsWith("https://")) {
          const a = el("a", "Open shared resource");
          a.href = post.resource_url;
          a.target = "_blank";
          a.rel = "noopener noreferrer";
          row.append(a);
        }
        if (post.canDelete)
          row.append(
            button("Remove message", async () => {
              await request("/api/church-life/group-workspace/" + id + "/posts/" + post.id, { method: "DELETE" });
              await open(id, offset);
            })
          );
        detail.append(row);
      }
      if (data.posts.length === 50) detail.append(button("Older messages", () => open(id, offset + 50)));
      if (offset) detail.append(button("Latest messages", () => open(id)));
      notice.textContent = "Group workspace loaded.";
    }
    await run(load);
    root.append(button("Refresh groups", load));
  }
  window.ChurpayGroupWorkspace = { render };
})();
