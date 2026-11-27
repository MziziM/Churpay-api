function safeUrl(value) {
  const u = new URL(value, location.origin);
  if (u.protocol !== "https:" && u.origin !== location.origin)
    throw new Error("The link is not available securely. Contact your church.");
  return u.href;
}
const $ = (id) => document.getElementById(id),
  el = (tag, text) => {
    const n = document.createElement(tag);
    if (text !== undefined) n.textContent = text;
    return n;
  };
const key = "churpay.member.web.session";
let token = sessionStorage.getItem(key) || "",
  profile = null,
  current = "Profile",
  generation = 0,
  authAttempt = 0;
function message(text, error = false) {
  $("notice").textContent = text;
  $("notice").setAttribute("role", error ? "alert" : "status");
}
async function request(path, { method = "GET", body, binary = false } = {}) {
  const captured = token,
    response = await fetch(path.startsWith("/api/") ? path : "/api" + path, {
      method,
      headers: {
        ...(captured ? { Authorization: "Bearer " + captured } : {}),
        ...(body ? { "Content-Type": "application/json" } : {}),
      },
      body: body ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(20000),
    });
  if (response.status === 401 && captured === token) {
    signOut();
    throw new Error("Your session ended. Sign in again.");
  }
  if (captured && captured !== token) throw new Error("Account changed. Open this page again.");
  if (binary && response.ok) return response.blob();
  const data = await response
    .json()
    .catch(() => ({ error: "The service did not return a valid response. Please retry." }));
  if (!response.ok)
    throw Object.assign(new Error(data.error || "Request failed."), { status: response.status, code: data.code });
  if (captured && captured !== token) throw new Error("Account changed. Open this page again.");
  return data;
}
function button(label, fn) {
  const b = el("button", label);
  b.type = "button";
  b.onclick = () => run(() => fn(b), b);
  return b;
}
async function run(fn, b) {
  if (b) b.disabled = true;
  message("");
  try {
    await fn();
  } catch (error) {
    message(error.message, true);
  } finally {
    if (b) b.disabled = b.dataset.completed === "true";
  }
}
function field(root, label, value = "", type = "text", options = []) {
  const l = el("label", label),
    input = el(type === "textarea" ? "textarea" : type === "select" ? "select" : "input");
  if (!["textarea", "select"].includes(type)) input.type = type;
  options.forEach((x) => {
    const o = el("option", x.label);
    o.value = x.value;
    input.append(o);
  });
  input.value = value ?? "";
  if (type === "checkbox") l.className = "check";
  l.append(input);
  root.append(l);
  return input;
}
function record(root, title, detail) {
  const row = el("section");
  row.className = "record";
  row.append(el("h3", title));
  if (detail) row.append(el("p", detail));
  root.append(row);
  return row;
}
function form(root, submit) {
  const f = el("form");
  f.onsubmit = (e) => {
    e.preventDefault();
    run(() => submit(f), f.querySelector("button[type=submit]"));
  };
  root.append(f);
  return f;
}
function submit(root, label) {
  const b = el("button", label);
  b.type = "submit";
  root.append(b);
  return b;
}
function paging(root, name, offset, count, size) {
  const controls = el("div");
  controls.className = "actions";
  const previous = button("Previous " + name.toLowerCase(), () => {
    pageOffsets[name] = Math.max(0, offset - size);
    return show(name);
  });
  const next = button("Next " + name.toLowerCase(), () => {
    pageOffsets[name] = offset + size;
    return show(name);
  });
  previous.disabled = offset === 0;
  next.disabled = count < size;
  controls.append(
    previous,
    el("span", count ? "Records " + (offset + 1) + "–" + (offset + count) : "No records on this page"),
    next
  );
  root.append(controls);
}
const pageOffsets = {};
function signOut() {
  generation++;
  authAttempt++;
  // signing out ends this sign-in on the server too, not only in this browser
  try { if (token) fetch("/api/auth/logout", { method: "POST", headers: { Authorization: "Bearer " + token }, keepalive: true }).catch(function () {}); } catch (_err) {}
  token = "";
  profile = null;
  sessionStorage.removeItem(key);
  for (const name of Object.keys(pageOffsets)) delete pageOffsets[name];
  $("content").replaceChildren();
  $("member").hidden = true;
  $("login").hidden = false;
  $("signOut").hidden = true;
  $("churchName").textContent = "My church";
  document.querySelectorAll('input[type="password"], input[data-pw-eye]').forEach((input) => {
    input.value = "";
    input.type = "password";
  });
  document.querySelectorAll("[data-two-factor]").forEach((form) => form.remove());
}
$("signOut").onclick = () => {
  signOut();
  message("Signed out of this browser tab.");
};
$("loginForm").onsubmit = (e) => {
  e.preventDefault();
  run(async () => {
    const attempt = ++authAttempt;
    document.querySelectorAll("[data-two-factor]").forEach((form) => form.remove());
    const fields = new FormData(e.target),
      data = await request("/auth/login", { method: "POST", body: Object.fromEntries(fields) });
    e.target.elements.password.value = "";
    if (data.requiresTwoFactor) {
      const f = form($("login"), async () => {
        const result = await request("/auth/login/admin/verify-2fa", {
          method: "POST",
          body: { challengeId: data.twoFactor.challengeId, code: code.value },
        });
        await accept(result, attempt);
        f.remove();
      });
      f.dataset.twoFactor = "true";
      const code = field(f, "Verification code", "", "text");
      code.autocomplete = "one-time-code";
      submit(f, "Verify sign-in");
      message("Enter the verification code sent to " + (data.twoFactor.emailMasked || "your registered contact") + ".");
      return;
    }
    await accept(data, attempt);
  }, e.target.querySelector("button"));
};
$("recoveryForm").onsubmit = (e) => {
  e.preventDefault();
  run(async () => {
    await request("/auth/password-reset/request", { method: "POST", body: Object.fromEntries(new FormData(e.target)) });
    message("If the account is eligible, a reset code will be sent to its registered contact.");
  }, e.target.querySelector("button"));
};
$("resetForm").onsubmit = (e) => {
  e.preventDefault();
  run(async () => {
    await request("/auth/password-reset/confirm", { method: "POST", body: Object.fromEntries(new FormData(e.target)) });
    e.target.reset();
    message("Password reset. Sign in with the new password.");
  }, e.target.querySelector("button"));
};
$("registerForm").onsubmit = (event) => {
  event.preventDefault();
  run(async () => {
    const attempt = ++authAttempt,
      form = event.target,
      body = Object.fromEntries(new FormData(form));
    if (body.password !== body.passwordConfirm) throw new Error("Passwords do not match.");
    body.acceptTerms = form.elements.acceptTerms.checked;
    body.acceptCookies = form.elements.acceptCookies.checked;
    delete body.passwordConfirm;
    const result = await request("/auth/register", { method: "POST", body });
    form.elements.password.value = "";
    form.elements.passwordConfirm.value = "";
    if (attempt !== authAttempt) return;
    if (result.verificationRequired) {
      $("registration").open = false;
      $("verification").open = true;
      $("verifyForm").elements.email.value = body.email;
      $("verifyForm").elements.code.focus();
      message("Account created. Enter the code sent to your email.");
    } else await accept(result, attempt);
  }, event.target.querySelector("button"));
};
$("verifyForm").onsubmit = (event) => {
  event.preventDefault();
  run(async () => {
    const attempt = ++authAttempt;
    const result = await request("/auth/verify-email", {
      method: "POST",
      body: Object.fromEntries(new FormData(event.target)),
    });
    if (attempt !== authAttempt) return;
    event.target.elements.code.value = "";
    if (result.signInRequired) {
      $("verification").open = false;
      $("loginForm").elements.identifier.value = event.target.elements.email.value;
      $("loginForm").elements.password.focus();
      message(result.message || "Email verified. Sign in to continue.");
    } else await accept(result, attempt);
  }, event.target.querySelector("button"));
};
$("resendVerification").onclick = (event) =>
  run(async () => {
    const email = $("verifyForm").elements.email;
    if (!email.reportValidity()) return;
    const result = await request("/auth/resend-verification", { method: "POST", body: { email: email.value } });
    message(
      result.alreadyVerified
        ? "Your email is already verified. Sign in above."
        : "A new verification code has been requested. Check your email."
    );
  }, event.target);
async function accept(data, attempt = authAttempt) {
  if (attempt !== authAttempt) throw new Error("Sign-in changed. Use the latest sign-in request.");
  if (!data.token) throw new Error("Sign-in could not be completed.");
  token = data.token;
  sessionStorage.setItem(key, token);
  await start();
}
async function start() {
  const data = await request("/auth/me");
  profile = data.profile || data.member;
  $("churchName").textContent = profile.churchName || "My church";
  $("login").hidden = true;
  $("member").hidden = false;
  $("signOut").hidden = false;
  const nav = $("navigation");
  nav.replaceChildren();
  for (const name of [
    "Profile",
    "Household",
    "Serving",
    "Groups",
    "Events",
    "Prayer",
    "Giving history",
    "Notifications",
  ]) {
    const b = button(name, () => show(name));
    b.dataset.page = name;
    nav.append(b);
  }
  await show(current);
}
async function show(name) {
  current = name;
  const turn = ++generation,
    content = $("content");
  content.replaceChildren();
  message("Loading " + name.toLowerCase() + "…");
  document
    .querySelectorAll("[data-page]")
    .forEach((b) => b.setAttribute("aria-current", b.dataset.page === name ? "page" : "false"));
  const root = el("div");
  root.append(el("h1", name));
  content.append(root);
  try {
    await pages[name](root);
    if (turn === generation) message("");
  } catch (error) {
    if (turn === generation) {
      message(error.message, true);
      root.append(button("Retry", () => show(name)));
    }
  }
}
async function renderEventHousehold(root, event) {
  const path = "/church-life/events/" + event.id + "/household";
  const data = await request(path);
  root.replaceChildren();
  root.append(el("h4", "Household registration"));
  if (!data.options.open)
    root.append(
      el(
        "p",
        "This event is " +
          (data.options.eventStatus === "PUBLISHED"
            ? "past its registration time"
            : data.options.eventStatus.toLowerCase()) +
          ". You can still review or cancel your booking."
      )
    );
  const booked = new Set();
  for (const booking of data.bookings) {
    const area = record(
      root,
      booking.status === "WAITLISTED" ? "Waiting for places" : "Places confirmed",
      booking.status === "WAITLISTED"
        ? "The church will confirm all attendees together when places become available."
        : "Each attendee has their own ticket."
    );
    for (const person of booking.attendees) {
      booked.add(person.memberPk);
      const line = el("p", person.name + (person.seatLabel ? " · " + person.seatLabel : ""));
      if (person.ticket?.webTicketUrl) {
        const link = el("a", "Open ticket for " + person.name);
        link.href = safeUrl(person.ticket.webTicketUrl);
        link.target = "_blank";
        link.rel = "noopener noreferrer";
        line.append(el("br"), link);
      }
      area.append(line);
    }
    if (booking.status === "WAITLISTED" && booking.consentVersion !== data.options.version) {
      area.append(
        el("p", "The event information changed. Review it to keep your household eligible for confirmation."),
        el("p", data.options.consentText || "Confirm your selected attendees.")
      );
      const ack = field(area, "I have reviewed the updated information", "", "checkbox");
      area.append(
        button("Save updated review", async () => {
          if (!ack.checked) throw new Error("Review the event information and tick the confirmation.");
          await request(path + "/" + booking.id + "/review", {
            method: "POST",
            body: { version: booking.version, optionsVersion: data.options.version, consentAccepted: true },
          });
          await renderEventHousehold(root, event);
        })
      );
    }
    area.append(
      button("Cancel this household booking", async () => {
        await request(path + "/" + booking.id + "/cancel", { method: "POST", body: { version: booking.version } });
        await show("Events");
        message("Household booking cancelled. All attendees were handled together.");
      })
    );
  }
  if (!data.options.enabled || !data.options.open) return;
  const available = data.eligible.filter((person) => !booked.has(person.id));
  if (!available.length) return;
  const f = form(root, async () => {
    const ids = choices.filter((x) => x.input.checked).map((x) => x.person.id);
    if (!ids.length) throw new Error("Choose at least one attendee.");
    if (!ack.checked) throw new Error("Review the information and confirm your selection.");
    const result = await request(path, {
      method: "POST",
      body: {
        clientActionId,
        memberIds: ids,
        optionsVersion: data.options.version,
        consentAccepted: true,
        joinWaitlist: !!waitlist?.checked,
      },
    });
    await renderEventHousehold(root, event);
    message(
      result.booking.status === "WAITLISTED"
        ? "Your household is on the waitlist. Places are not confirmed yet."
        : "Your household places are confirmed."
    );
  });
  f.append(
    el("h4", "Choose attendees"),
    el(
      "p",
      "Choose yourself or linked children. Add a missing child in Household; ask the church to verify an existing child profile."
    )
  );
  const choices = available.map((person) => ({ person, input: field(f, person.full_name, "", "checkbox") }));
  if (data.options.consentText) {
    const information = el("p", data.options.consentText);
    information.style.whiteSpace = "pre-wrap";
    f.append(information);
  }
  const ack = field(f, "I have reviewed the event information and confirm these attendees", "", "checkbox");
  const waitlist = data.options.waitlistEnabled
    ? field(f, "If there are not enough places, add everyone selected to the waitlist", "", "checkbox")
    : null;
  const clientActionId = crypto.randomUUID();
  submit(f, "Submit household registration");
  f.append(button("Cancel selection", () => renderEventHousehold(root, event)));
}

const pages = {
  async Profile(root) {
    const f = form(root, async () => {
      const data = await request("/auth/profile/me", {
        method: "PATCH",
        body: { fullName: name.value, phone: phone.value, email: email.value },
      });
      profile = data.profile;
      message("Profile saved.");
    });
    const name = field(f, "Full name", profile.fullName),
      phone = field(f, "Phone", profile.phone, "tel"),
      email = field(f, "Email", profile.email, "email");
    submit(f, "Save profile");
    root.append(
      button("Sign out all devices", async () => {
        await request("/auth/sessions/revoke", { method: "POST" });
        signOut();
        message("All previous sessions ended. Sign in to continue.");
      })
    );
  },
  async Household(root) {
    root.append(
      el(
        "p",
        "Add a new child to your household. If your child already has a church record, ask the church team to link it before creating another."
      )
    );
    const create = button("Add child", () => {
      create.disabled = true;
      create.dataset.completed = "true";
      const actionId = crypto.randomUUID();
      const f = form(root, async () => {
        await request("/church-life/household/children", {
          method: "POST",
          body: {
            clientActionId: actionId,
            childName: name.value,
            dateOfBirth: dob.value,
            schoolGrade: grade.value,
            relationship: relationship.value,
            shareAddress: share.value === "yes",
          },
        });
        await show("Household");
        message(
          "Child added. Review their safety information and ask the church team to review collectors before check-in."
        );
      });
      f.append(el("h2", "New child"));
      const name = field(f, "Child’s full name"),
        dob = field(f, "Date of birth", "", "date"),
        grade = field(f, "School grade · optional"),
        relationship = field(f, "Relationship", "CHILD", "select", [
          { value: "CHILD", label: "Child" },
          { value: "STEP_CHILD", label: "Stepchild" },
        ]),
        share = field(f, "Use my household address", "yes", "select", [
          { value: "yes", label: "Yes" },
          { value: "no", label: "No" },
        ]);
      name.required = true;
      dob.required = true;
      name.maxLength = 160;
      grade.maxLength = 80;
      submit(f, "Save child");
      f.append(
        button("Cancel", () => {
          f.remove();
          create.disabled = false;
          delete create.dataset.completed;
        })
      );
      name.focus();
    });
    root.append(create);
    const data = await request("/church-life/household/children");
    for (const child of data.children || []) {
      const row = record(
        root,
        child.childName || child.childMemberName,
        "Safety information is shared with authorised children’s ministry staff."
      );
      row.append(
        button("Edit safety information", async () => {
          const detail = await request("/church-life/household-children/" + child.id + "/safety");
          const old = row.querySelector("form");
          if (old) old.remove();
          let version = detail.child.safety_version;
          const f = form(row, async () => {
            const saved = await request("/church-life/household-children/" + child.id + "/safety", {
              method: "PUT",
              body: {
                version,
                allergyStatus: status.value,
                allergyNotes: allergy.value,
                medicalNotes: medical.value,
                emergencyContactName: contact.value,
                emergencyContactPhone: phone.value,
              },
            });
            version = saved.child.safety_version;
            message("Safety information saved.");
          });
          const c = detail.child,
            status = field(f, "Allergy status", c.allergy_status, "select", [
              { value: "UNKNOWN", label: "Not yet confirmed" },
              { value: "NONE", label: "No known allergies" },
              { value: "RECORDED", label: "Allergies recorded" },
            ]),
            allergy = field(f, "Allergy details", c.allergy_notes, "textarea"),
            medical = field(f, "Medical instructions", c.medical_notes, "textarea"),
            contact = field(f, "Emergency contact", c.emergency_contact_name),
            phone = field(f, "Emergency phone", c.emergency_contact_phone, "tel");
          submit(f, "Save safety information");
          f.append(
            el(
              "p",
              "Collector permissions: " +
                (detail.collectors.map((x) => x.full_name + " (" + x.status.toLowerCase() + ")").join(", ") ||
                  "Awaiting staff review")
            )
          );
          f.append(button("Close editor", () => f.remove()));
        })
      );
    }
    if (!data.children?.length) root.append(el("p", "No children are linked to your household yet."));
  },
  async Serving(root) {
    const data = await request("/church-life/serving");
    for (const a of data.assignments) {
      const row = record(root, a.title, String(a.schedule_date).slice(0, 10) + " · " + a.status.toLowerCase());
      if (["ASSIGNED", "CONFIRMED", "DECLINED"].includes(a.status)) {
        for (const status of ["CONFIRMED", "DECLINED"])
          row.append(
            button(status === "CONFIRMED" ? "Accept assignment" : "Decline assignment", async () => {
              await request("/church-life/serving/" + a.id + "/respond", {
                method: "POST",
                body: { version: a.version, status },
              });
              await show("Serving");
            })
          );
      }
      if (["ASSIGNED", "CONFIRMED"].includes(a.status)) {
        const reason = field(row, "Replacement reason");
        row.append(
          button(a.replacement_request_id ? "Update replacement request" : "Ask for replacement", async () => {
            await request("/church-life/serving/" + a.id + "/replacement", {
              method: "POST",
              body: { reason: reason.value },
            });
            await show("Serving");
          })
        );
      }
      if (a.replacement_request_id)
        row.append(
          button("Cancel replacement request", async () => {
            await request("/church-life/serving/" + a.id + "/replacement", { method: "DELETE" });
            await show("Serving");
          })
        );
    }
    if (!data.assignments.length) root.append(el("p", "No published assignments yet."));
    root.append(el("h2", "Unavailable dates"));
    const availability = await request("/church-life/availability");
    for (const b of availability.blockouts) {
      const row = record(
        root,
        new Date(b.starts_at).toLocaleString() + " – " + new Date(b.ends_at).toLocaleString(),
        b.reason
      );
      row.append(
        button("Remove unavailable period", async () => {
          await request("/church-life/availability/" + b.id, { method: "DELETE" });
          await show("Serving");
        })
      );
    }
    const f = form(root, async () => {
      await request("/church-life/availability", {
        method: "POST",
        body: {
          startsAt: new Date(from.value).toISOString(),
          endsAt: new Date(to.value).toISOString(),
          reason: reason.value,
        },
      });
      await show("Serving");
    });
    const from = field(f, "Unavailable from", "", "datetime-local"),
      to = field(f, "Available again", "", "datetime-local"),
      reason = field(f, "Reason · optional");
    submit(f, "Save unavailable period");
  },
  async Groups(root) {
    const data = await request("/church-life/group-workspace");
    const joined = data.groups.filter((g) => g.joined || g.manages);
    for (const g of data.groups.filter((g) => !g.joined && !g.manages)) {
      const row = record(root, g.name, g.description);
      row.append(el("p", g.request_status === "PENDING" ? "Your join request is waiting for the leader." : ""));
      const note = field(row, "Message to the leader · optional");
      row.append(
        button(g.request_status === "PENDING" ? "Update join request" : "Request to join", async () => {
          await request("/church-life/group-workspace/" + g.id + "/join", {
            method: "POST",
            body: { message: note.value },
          });
          await show("Groups");
        })
      );
    }
    for (const g of joined.filter((g) => g.joined && !g.manages)) {
      const row = record(root, "Membership · " + g.name);
      row.append(
        button("Leave group", async () => {
          await request("/church-life/group-workspace/" + g.id + "/leave", { method: "POST" });
          await show("Groups");
        })
      );
    }
    if (joined.length) {
      const area = el("section");
      root.append(area);
      await window.ChurpayGroupWorkspace.render(area, {
        request: async (path, options) =>
          path === "/api/church-life/group-workspace" ? { groups: joined } : request(path, options),
      });
    } else root.append(el("p", "Your approved groups will appear here."));
  },
  async Events(root) {
    const section = el("section");
    root.append(section);
    try {
      const offset = pageOffsets.Refunds || 0;
      const refunds = await request("/church-life/event-refund-requests?offset=" + offset);
      if (refunds.total || offset) {
        section.append(el("h2", "Ticket refunds"));
        const labels = {
          REQUESTED: "Queued",
          SUBMITTING: "Awaiting provider verification",
          SUBMITTED: "Submitted to the provider",
          COMPLETED: "Completed",
          NEEDS_REVIEW: "Church follow-up needed",
        };
        for (const refund of refunds.requests)
          record(
            section,
            refund.title,
            "R " +
              Number(refund.amount).toFixed(2) +
              " · " +
              (labels[refund.status] || refund.status) +
              (refund.provider_reference ? " · Reference " + refund.provider_reference : "")
          );
        const controls = el("div");
        controls.className = "actions";
        const previous = button("Previous refunds", () => {
          pageOffsets.Refunds = Math.max(0, offset - 50);
          return show("Events");
        });
        const next = button("Next refunds", () => {
          pageOffsets.Refunds = offset + 50;
          return show("Events");
        });
        previous.disabled = offset === 0;
        next.disabled = offset + refunds.requests.length >= refunds.total;
        controls.append(previous, el("span", refunds.total + " refund requests"), next);
        section.append(controls);
      }
    } catch (error) {
      section.append(el("p", "Ticket refunds could not be loaded. Refresh to retry."));
    }
    const bookedEventIds = new Set();
    try {
      const offset = pageOffsets.HouseholdEvents || 0;
      const mine = await request("/church-life/event-household-bookings?offset=" + offset);
      if (mine.total || offset) {
        const section = el("section");
        section.append(el("h2", "Your household bookings"));
        root.append(section);
        for (const event of mine.events) {
          bookedEventIds.add(event.id);
          const area = record(
            section,
            event.title,
            event.booking_count +
              " household booking" +
              (event.booking_count === 1 ? "" : "s") +
              (event.status !== "PUBLISHED" ? " · Event " + event.status.toLowerCase() : "")
          );
          const details = el("section");
          area.append(
            button("Review household booking", () => renderEventHousehold(details, event)),
            details
          );
        }
        const previous = button("Previous household events", () => {
          pageOffsets.HouseholdEvents = Math.max(0, offset - 50);
          return show("Events");
        });
        const next = button("Next household events", () => {
          pageOffsets.HouseholdEvents = offset + 50;
          return show("Events");
        });
        previous.disabled = offset === 0;
        next.disabled = offset + mine.events.length >= mine.total;
        const controls = el("div");
        controls.className = "actions";
        controls.append(previous, el("span", mine.total + " booked events"), next);
        section.append(controls);
      }
    } catch (error) {
      root.append(el("p", "Household bookings could not be loaded. Refresh to retry."));
    }
    const offset = pageOffsets.Events || 0;
    const data = await request("/church-life/events?limit=50&offset=" + offset);
    for (const event of data.events || []) {
      const row = record(
        root,
        event.title,
        new Date(event.startsAt).toLocaleString() + " · " + (event.venue || "Venue to be confirmed")
      );
      row.append(el("p", event.description || ""));
      if (event.householdRegistrationEnabled) {
        if (bookedEventIds.has(event.id)) {
          row.append(el("p", "Review this event under Your household bookings above."));
          continue;
        }
        const household = el("section");
        row.append(
          button("Open household registration", () => renderEventHousehold(household, event)),
          household
        );
        continue;
      }
      const active = ["REGISTERED", "CHECKED_IN"].includes(event.myRegistrationStatus);
      if (active) {
        row.append(
          button("Open my ticket", async () => {
            const result = await request("/church-life/events/" + event.id + "/ticket");
            const target =
              result.ticket?.webTicketUrl || result.ticket?.ticketUrl || result.ticket?.webUrl || result.ticket?.url;
            if (!target)
              throw new Error("Ticket link is unavailable. Contact the church with event reference " + event.id);
            const link = el("a", "Open ticket");
            link.href = safeUrl(target);
            link.target = "_blank";
            link.rel = "noopener noreferrer";
            row.append(link);
          })
        );
        row.append(
          button("Cancel registration", async () => {
            const result = await request("/church-life/events/" + event.id + "/cancel", { method: "POST" });
            await show("Events");
            message(
              result.refund
                ? "Registration cancelled. The ticket refund status is shown above."
                : "Registration cancelled."
            );
          })
        );
      } else
        row.append(
          button(event.isTicketed && Number(event.price) > 0 ? "Continue to ticket payment" : "Register", async (b) => {
            if (event.isTicketed && Number(event.price) > 0) {
              const pendingKey = "churpay.member.pending-ticket:" + profile.id + ":" + event.id;
              const pendingId = sessionStorage.getItem(pendingKey);
              if (pendingId) {
                const pending = await request("/payment-intents/" + pendingId);
                const state = String(pending.status || pending.intent?.status || "PENDING").toUpperCase();
                if (!["FAILED", "CANCELLED", "CANCELED", "EXPIRED"].includes(state)) {
                  message(
                    "An earlier checkout already exists. Reference: " +
                      pendingId +
                      ". Check Giving history for confirmation before starting another payment."
                  );
                  return;
                }
                sessionStorage.removeItem(pendingKey);
              }
              const result = await request("/church-life/events/" + event.id + "/ticket-checkout", {
                method: "POST",
                body: { quantity: 1 },
              });
              if (result.paymentIntentId) sessionStorage.setItem(pendingKey, result.paymentIntentId);
              const url = result.checkoutUrl || result.paymentUrl;
              if (!url) {
                await show("Events");
                return;
              }
              b.dataset.completed = "true";
              b.textContent = "Checkout ready";
              const link = el("a", "Open secure checkout");
              link.href = safeUrl(url);
              link.target = "_blank";
              link.rel = "noopener noreferrer";
              row.append(
                link,
                el(
                  "p",
                  "Payment reference: " +
                    result.paymentIntentId +
                    ". If confirmation is delayed, check your history before paying again."
                )
              );
            } else {
              await request("/church-life/events/" + event.id + "/register", { method: "POST" });
              await show("Events");
            }
          })
        );
    }
    if (!data.events?.length) root.append(el("p", offset ? "No more events." : "No upcoming published events."));
    paging(root, "Events", offset, (data.events || []).length, 50);
  },
  async Prayer(root) {
    const f = form(root, async () => {
      await request("/church-life/prayer-requests", {
        method: "POST",
        body: { subject: subject.value, message: body.value, visibility: visibility.value, clientActionId: actionId },
      });
      pageOffsets.Prayer = 0;
      await show("Prayer");
      message("Prayer request saved.");
    });
    const subject = field(f, "Subject"),
      body = field(f, "Prayer request", "", "textarea"),
      visibility = field(f, "Who may see it?", "RESTRICTED", "select", [
        { value: "RESTRICTED", label: "Pastoral team" },
        { value: "CHURCH", label: "Church prayer feed" },
      ]);
    let actionId = crypto.randomUUID();
    submit(f, "Share prayer request");
    const offset = pageOffsets.Prayer || 0;
    const data = await request("/church-life/prayer-requests?limit=50&offset=" + offset);
    for (const prayer of data.prayerRequests || []) {
      const row = record(root, prayer.subject || "Prayer request", prayer.message);
      if (prayer.memberPk === profile.id || prayer.memberId === profile.id)
        row.append(
          button("Close request", async () => {
            await request("/church-life/prayer/" + prayer.id + "/close", { method: "POST" });
            await show("Prayer");
          })
        );
    }
    paging(root, "Prayer", offset, (data.prayerRequests || []).length, 50);
  },
  async "Giving history"(root) {
    root.append(
      button("Give to my church", async () => {
        const code = profile.churchJoinCode || profile.joinCode;
        if (!code) throw new Error("Your church join code is unavailable. Ask the church administrator.");
        const handoff = await request("/external-giving/handoff", { method: "POST" });
        const url = new URL("https://churpay.com/g/" + encodeURIComponent(code));
        url.searchParams.set("s", handoff.token);
        location.assign(url.href);
      })
    );
    let offset = 0;
    const area = el("div");
    root.append(area);
    async function load() {
      const data = await request("/churches/me/transactions?limit=50&offset=" + offset);
      area.replaceChildren();
      for (const t of data.transactions || []) {
        const row = record(
          area,
          t.fundName || "Giving",
          new Date(t.createdAt).toLocaleString() + " · R" + Number(t.amount).toFixed(2) + " · " + t.status
        );
        row.append(el("p", "Reference: " + (t.reference || t.paymentIntentId || t.id)));
        if (["PAID", "CONFIRMED", "COMPLETED"].includes(t.status))
          row.append(
            button("Download receipt", async () => {
              const blob = await request("/transactions/" + t.id + "/receipt", { binary: true }),
                url = URL.createObjectURL(blob),
                a = el("a", "Download receipt PDF");
              a.href = url;
              a.download = "churpay-receipt-" + t.id + ".pdf";
              row.append(a);
              a.click();
              setTimeout(() => URL.revokeObjectURL(url), 60000);
            })
          );
      }
      const controls = el("div");
      controls.className = "actions";
      const prev = button("Previous", async () => {
          offset = Math.max(0, offset - 50);
          await load();
        }),
        next = button("Next", async () => {
          offset += 50;
          await load();
        });
      prev.disabled = offset === 0;
      next.disabled = offset + (data.transactions || []).length >= data.meta.count;
      controls.append(prev, el("span", data.meta.count + " records"), next);
      area.append(controls);
    }
    await load();
  },
  async Notifications(root) {
    let offset = 0;
    const area = el("div");
    root.append(area);
    async function load() {
      const data = await request("/notifications?limit=50&offset=" + offset);
      area.replaceChildren();
      for (const n of data.notifications || []) {
        const row = record(area, n.title, n.body);
        row.append(el("small", new Date(n.createdAt).toLocaleString()));
        if (!n.readAt)
          row.append(
            button("Mark as read", async () => {
              await request("/notifications/" + n.id + "/read", { method: "POST" });
              await load();
            })
          );
      }
      const prev = button("Previous", async () => {
          offset = Math.max(0, offset - 50);
          await load();
        }),
        next = button("Next", async () => {
          offset += 50;
          await load();
        });
      prev.disabled = offset === 0;
      next.disabled = (data.notifications || []).length < 50;
      area.append(prev, next);
    }
    await load();
  },
};
if (token) run(start);
