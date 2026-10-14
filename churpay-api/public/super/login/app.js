(function () {
  "use strict";

  const THEME_KEY = "churpay.admin.theme";
  const TOKEN_KEY = "churpay.super.token";
  const urlParams = new URLSearchParams(window.location.search);
  const requestedContext = String(urlParams.get("for") || "").toLowerCase();
  const loginContext = requestedContext === "support" || requestedContext === "sales" ? requestedContext : "owner";
  // Both workspaces sign in to the beta portals; Classic stays reachable at /super/?classic=1.
  const loginDestination = loginContext === "support" ? "/super/support-beta.html" : loginContext === "sales" ? "/super/sales-beta.html" : "/super/beta.html";
  const loginPath = loginContext === "owner" ? "/super/login/" : `/super/login/?for=${loginContext}`;
  const signInLabel = () => (loginContext === "support" ? "Sign in to support" : loginContext === "sales" ? "Sign in to sales" : "Sign in");
  // A sales rep can only use the sales workspace, whichever sign-in link they came through.
  const destinationFor = (profile) => {
    const role = String(profile?.superRole || "").toUpperCase();
    if (role === "SALES") return "/super/sales-beta.html";
    if (role === "ACCOUNTANT" || role === "HR" || role === "STANDBY") return "/super/team-beta.html"; // staff (2026-10-08)
    return loginDestination;
  };

  function applyTheme() {
    try {
      const rawPreference = String(window.localStorage.getItem(THEME_KEY) || "light").toLowerCase();
      const resolvedTheme = rawPreference === "dark" ? "dark" : "light";
      document.documentElement.setAttribute("data-theme", resolvedTheme);
    } catch (_err) {
      document.documentElement.setAttribute("data-theme", "light");
    }
  }

  function parseJson(text) {
    if (!text) return null;
    try {
      return JSON.parse(text);
    } catch (_err) {
      return null;
    }
  }

  async function promptAction(options) {
    const settings = options || {};
    const dialog = document.getElementById("promptDialog");
    const title = document.getElementById("promptTitle");
    const body = document.getElementById("promptBody");
    const label = document.getElementById("promptLabel");
    const input = document.getElementById("promptInput");
    const cancelBtn = document.getElementById("promptCancelBtn");
    const okBtn = document.getElementById("promptOkBtn");
    const blockingDialogOpen =
      !!dialog &&
      !dialog.open &&
      !!Array.from(document.querySelectorAll("dialog[open]")).find((node) => node !== dialog);

    if (!dialog || !title || !body || !label || !input || !cancelBtn || !okBtn || typeof dialog.showModal !== "function" || blockingDialogOpen) {
      const typed = window.prompt(settings.body || settings.title || "Enter value", settings.value || "");
      return typed === null ? null : String(typed);
    }

    return new Promise((resolve) => {
      title.textContent = settings.title || "Enter details";
      body.textContent = settings.body || "Please enter a value.";
      label.textContent = settings.label || "Value";
      input.type = settings.inputType || "text";
      input.placeholder = settings.placeholder || "";
      input.value = settings.value == null ? "" : String(settings.value);
      cancelBtn.textContent = settings.cancelLabel || "Cancel";
      okBtn.textContent = settings.okLabel || "Submit";
      okBtn.className = `btn ${settings.okVariant === "danger" ? "danger" : "primary"}`;

      const onEnter = (event) => {
        if (event.key !== "Enter") return;
        event.preventDefault();
        okBtn.click();
      };

      const onClose = () => {
        const accepted = dialog.returnValue === "ok";
        const typed = accepted ? String(input.value || "") : null;
        input.removeEventListener("keydown", onEnter);
        dialog.removeEventListener("close", onClose);
        resolve(typed);
      };

      input.addEventListener("keydown", onEnter);
      dialog.addEventListener("close", onClose);
      dialog.showModal();
      window.setTimeout(() => input.focus(), 20);
    });
  }

  async function alertAction(options) {
    const settings = options || {};
    const dialog = document.getElementById("confirmDialog");
    const title = document.getElementById("confirmTitle");
    const body = document.getElementById("confirmBody");
    const cancelBtn = document.getElementById("confirmCancelBtn");
    const okBtn = document.getElementById("confirmOkBtn");
    const blockingDialogOpen =
      !!dialog &&
      !dialog.open &&
      !!Array.from(document.querySelectorAll("dialog[open]")).find((node) => node !== dialog);

    if (!dialog || !title || !body || !cancelBtn || !okBtn || typeof dialog.showModal !== "function" || blockingDialogOpen) {
      window.alert(settings.body || settings.title || "Done");
      return;
    }

    return new Promise((resolve) => {
      title.textContent = settings.title || "Notice";
      body.textContent = settings.body || "";
      okBtn.textContent = settings.okLabel || "OK";
      okBtn.className = `btn ${settings.okVariant === "danger" ? "danger" : "primary"}`;
      cancelBtn.classList.add("hidden");

      const onCancel = (event) => {
        event.preventDefault();
        dialog.close("ok");
      };

      const onClose = () => {
        cancelBtn.classList.remove("hidden");
        cancelBtn.removeEventListener("click", onCancel);
        dialog.removeEventListener("close", onClose);
        resolve();
      };

      cancelBtn.addEventListener("click", onCancel);
      dialog.addEventListener("close", onClose);
      dialog.showModal();
    });
  }

  async function handlePasswordResetFromUrl(showError, showStatus) {
    const urlParams = new URLSearchParams(window.location.search);
    const token = String(urlParams.get("token") || "").trim();
    if (!token) return;

    showError("");
    showStatus("");
    try {
      const statusResponse = await fetch(`/api/super/reset-password/status?token=${encodeURIComponent(token)}`);
      const statusData = parseJson(await statusResponse.text()) || {};
      if (!statusResponse.ok || statusData?.valid !== true) {
        showError(statusData?.error || "This reset link is invalid or has already been used.");
        const cleanUrl = `${window.location.origin}${loginPath}`;
        window.history.replaceState({}, "", cleanUrl);
        return;
      }
    } catch (_err) {
      showError("We could not verify this reset link. Please request a new one.");
      return;
    }

    const newPassword = String(
      (await promptAction({
        title: "Set a new password",
        body: loginContext === "support" ? "Enter your new password to finish resetting your support account." : loginContext === "sales" ? "Enter your new password for the Churpay CRM." : "Enter your new password to finish resetting your owner account.",
        label: "New password",
        placeholder: "Minimum 8 characters",
        okLabel: "Reset password",
        cancelLabel: "Cancel",
        okVariant: "primary",
        inputType: "password",
      })) || ""
    ).trim();
    if (!newPassword) return;
    if (newPassword.length < 8) {
      showError("Password must be at least 8 characters.");
      return;
    }

    try {
      showStatus("Resetting your password...");
      const response = await fetch("/api/super/reset-password", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ token, newPassword }),
      });
      const data = parseJson(await response.text()) || {};
      if (!response.ok) throw new Error(data?.error || "Failed to reset password");
      showStatus("");
      const cleanUrl = `${window.location.origin}${loginPath}`;
      window.history.replaceState({}, "", cleanUrl);
      await alertAction({
        title: "Password reset",
        body: data?.message || "Password reset successful.",
        okLabel: "Back to sign in",
      });
      window.location.replace(cleanUrl);
    } catch (err) {
      showStatus("");
      showError(err?.message || "Failed to reset password. Please try again.");
    }
  }

  function init() {
    applyTheme();

    const form = document.getElementById("loginForm");
    const authContextChip = document.getElementById("authContextChip");
    const authTitle = document.getElementById("authTitle");
    const authSub = document.getElementById("authSub");
    const authView = document.getElementById("workspaceAuthView");
    const portalVisualKicker = document.getElementById("portalVisualKicker");
    const portalVisualTitle = document.getElementById("portalVisualTitle");
    const portalVisualBody = document.getElementById("portalVisualBody");
    const credentialFields = document.getElementById("credentialFields");
    const identifierInput = document.getElementById("identifierInput");
    const passwordInput = document.getElementById("passwordInput");
    const twoFactorFields = document.getElementById("twoFactorFields");
    const twoFactorHint = document.getElementById("twoFactorHint");
    const twoFactorCodeInput = document.getElementById("twoFactorCodeInput");
    const twoFactorResendBtn = document.getElementById("twoFactorResendBtn");
    const twoFactorBackBtn = document.getElementById("twoFactorBackBtn");
    const forgotPasswordLink = document.getElementById("forgotPasswordLink");
    const loginBtn = document.getElementById("loginBtn");
    const authError = document.getElementById("authError");
    const authStatus = document.getElementById("authStatus");

    if (!form || !identifierInput || !passwordInput || !loginBtn || !authError) return;

    if (loginContext === "support") {
      if (authView) {
        authView.classList.remove("portal-auth--super");
        authView.classList.add("portal-auth--support");
      }
      document.title = "Churpay Support Sign In";
      const meta = document.querySelector('meta[name="description"]');
      if (meta) meta.setAttribute("content", "Churpay support workspace login");
      if (authContextChip) authContextChip.textContent = "Support workspace";
      if (authTitle) authTitle.textContent = "Welcome back.";
      if (authSub) authSub.textContent = "Sign in to help churches with onboarding and account issues.";
      if (portalVisualKicker) portalVisualKicker.textContent = "Church support";
      if (portalVisualTitle) portalVisualTitle.textContent = "Help churches move forward.";
      if (portalVisualBody) portalVisualBody.textContent = "Resolve onboarding, verification and account issues with clarity and care.";
      identifierInput.placeholder = "support@churpay.com";
      loginBtn.textContent = signInLabel();
    } else if (loginContext === "sales") {
      if (authView) {
        authView.classList.remove("portal-auth--super");
        authView.classList.add("portal-auth--support");
      }
      document.title = "Churpay Sales Sign In";
      const meta = document.querySelector('meta[name="description"]');
      if (meta) meta.setAttribute("content", "Churpay sales workspace login");
      if (authContextChip) authContextChip.textContent = "Sales workspace";
      if (authTitle) authTitle.textContent = "Welcome back.";
      if (authSub) authSub.textContent = "Sign in to your pipeline.";
      if (portalVisualKicker) portalVisualKicker.textContent = "Church growth";
      if (portalVisualTitle) portalVisualTitle.textContent = "Every church, one next step.";
      if (portalVisualBody) portalVisualBody.textContent = "Your leads, your follow-ups and what happens next, in one place.";
      identifierInput.placeholder = "you@churpay.com";
      loginBtn.textContent = signInLabel();
      // Reps reset their own password by email (founder 2026-10-14, 'add it'); the owner can still issue one from
      // CRM › Sales team.
    } else {
      if (authContextChip) authContextChip.textContent = "Owner workspace";
      if (authTitle) authTitle.textContent = "Welcome back.";
      if (authSub) authSub.textContent = "Sign in to manage churches and platform settings.";
      identifierInput.placeholder = "super@churpay.com";
      loginBtn.textContent = signInLabel();
    }

    const state = {
      twoFactor: null,
    };

    const existingToken = window.localStorage.getItem(TOKEN_KEY);
    if (existingToken) {
      fetch("/api/super/me", { headers: { Authorization: `Bearer ${existingToken}` } })
        .then(async (res) => {
          if (res.ok) {
            const me = parseJson(await res.text()) || {};
            window.location.assign(destinationFor(me.profile));
            return;
          }
          window.localStorage.removeItem(TOKEN_KEY);
        })
        .catch(() => window.localStorage.removeItem(TOKEN_KEY));
    }

    function showError(message) {
      if (!message) {
        authError.classList.add("hidden");
        authError.textContent = "";
        return;
      }
      authError.classList.remove("hidden");
      authError.textContent = message;
    }

    function showStatus(message) {
      if (!authStatus) return;
      if (!message) {
        authStatus.classList.add("hidden");
        authStatus.textContent = "";
        return;
      }
      authStatus.classList.remove("hidden");
      authStatus.textContent = message;
    }

    function setAuthStep(twoFactorPayload) {
      const challengeId = String(twoFactorPayload?.challengeId || "").trim();
      const active = !!challengeId;
      state.twoFactor = active
        ? {
            challengeId,
            emailMasked: String(twoFactorPayload?.emailMasked || "").trim(),
            whatsappMasked: String(twoFactorPayload?.whatsappMasked || "").trim(),
          }
        : null;

      credentialFields?.classList.toggle("hidden", active);
      twoFactorFields?.classList.toggle("hidden", !active);
      identifierInput.required = !active;
      passwordInput.required = !active;
      if (twoFactorCodeInput) {
        twoFactorCodeInput.required = active;
        if (!active) twoFactorCodeInput.value = "";
      }
      if (twoFactorHint) {
        const masked = twoFactorDestinationLabel(state.twoFactor);
        twoFactorHint.textContent = active
          ? `Enter the 6-digit sign-in code sent to ${masked}.`
          : "Enter the 6-digit sign-in code.";
      }
      loginBtn.textContent = active ? "Verify code" : signInLabel();
      window.setTimeout(() => {
        if (active && twoFactorCodeInput) twoFactorCodeInput.focus();
        else identifierInput.focus();
      }, 0);
    }

    function twoFactorDestinationLabel(twoFactorPayload) {
      const emailMasked = String(twoFactorPayload?.emailMasked || "").trim();
      const whatsappMasked = String(twoFactorPayload?.whatsappMasked || "").trim();
      if (emailMasked && whatsappMasked) return `${emailMasked} and WhatsApp ${whatsappMasked}`;
      return emailMasked || (whatsappMasked ? `WhatsApp ${whatsappMasked}` : "your email");
    }

    twoFactorBackBtn?.addEventListener("click", function () {
      setAuthStep(null);
      showError("");
    });

    twoFactorResendBtn?.addEventListener("click", async function () {
      const challengeId = state.twoFactor?.challengeId || "";
      if (!challengeId) {
        showError("Two-factor challenge is missing. Please sign in again.");
        return;
      }
      const previousLabel = twoFactorResendBtn.textContent;
      twoFactorResendBtn.disabled = true;
      twoFactorResendBtn.textContent = "Sending...";
      try {
        showError("");
        showStatus("");
        const response = await fetch("/api/super/login/resend-2fa", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ challengeId }),
        });
        const json = parseJson(await response.text()) || {};
        if (!response.ok) throw new Error(json?.error || "Could not resend verification code");
        if (!json?.requiresTwoFactor || !json?.twoFactor?.challengeId) {
          throw new Error("Could not resend verification code");
        }
        setAuthStep(json.twoFactor || {});
        showStatus(`New verification code sent to ${twoFactorDestinationLabel(json?.twoFactor)}.`);
      } catch (err) {
        showStatus("");
        showError(err?.message || "Could not resend verification code.");
      } finally {
        twoFactorResendBtn.disabled = false;
        twoFactorResendBtn.textContent = previousLabel || "Resend code";
      }
    });

    forgotPasswordLink?.addEventListener("click", async function (event) {
      event.preventDefault();
      const email = String(
        (await promptAction({
          title: loginContext === "support" ? "Reset support password" : loginContext === "sales" ? "Reset your CRM password" : "Reset owner password",
          body: "Enter the email you use to sign in. We’ll send password reset instructions if the account exists.",
          label: "Email",
          placeholder: loginContext === "sales" ? "you@churpay.com" : "super@churpay.com",
          value: identifierInput.value || "",
          okLabel: "Send reset",
          cancelLabel: "Cancel",
          okVariant: "primary",
          inputType: "email",
        })) || ""
      ).trim();
      if (!email) return;

      try {
        showError("");
        showStatus("Sending reset instructions...");
        const response = await fetch("/api/super/forgot-password", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ email }),
        });
        const data = parseJson(await response.text()) || {};
        if (!response.ok) throw new Error(data?.error || "Failed to send reset link");
        showStatus(data?.message || "If that email exists, a reset link has been sent.");
      } catch (err) {
        showStatus("");
        showError(err?.message || "Failed to send reset link. Please try again.");
      }
    });

    form.addEventListener("submit", async function (event) {
      event.preventDefault();
      showError("");
      loginBtn.disabled = true;
      loginBtn.textContent = state.twoFactor ? "Verifying..." : "Signing in...";

      try {
        let finalPayload = null;

        if (state.twoFactor) {
          const code = String(twoFactorCodeInput?.value || "").trim();
          if (!code) throw new Error("Two-factor code is required");

          const verifyResponse = await fetch("/api/super/login/verify-2fa", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
              challengeId: state.twoFactor.challengeId,
              code,
            }),
          });
          const verifyJson = parseJson(await verifyResponse.text()) || {};
          if (!verifyResponse.ok) throw new Error(verifyJson?.error || "Two-factor verification failed");
          finalPayload = verifyJson;
        } else {
          const signInResponse = await fetch("/api/super/login", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
              identifier: identifierInput.value,
              password: passwordInput.value,
            }),
          });
          const signInJson = parseJson(await signInResponse.text()) || {};
          if (!signInResponse.ok) throw new Error(signInJson?.error || "Login failed");

          if (signInJson?.requiresTwoFactor) {
            setAuthStep(signInJson.twoFactor || {});
            showError(`Verification code sent to ${twoFactorDestinationLabel(signInJson?.twoFactor)}.`);
            return;
          }

          finalPayload = signInJson;
        }

        if (!finalPayload?.token) throw new Error("Login failed");
        window.localStorage.setItem(TOKEN_KEY, finalPayload.token);
        window.location.assign(destinationFor(finalPayload.profile));
      } catch (err) {
        showError(err?.message || "Login failed");
      } finally {
        loginBtn.disabled = false;
        loginBtn.textContent = state.twoFactor ? "Verify code" : signInLabel();
      }
    });

    // passkeys (2026-10-09): the device's face, finger or PIN instead of the password and the code
    const passkeyBtn = document.getElementById("passkeyBtn");
    if (passkeyBtn && window.ChurpayPasskeys && window.ChurpayPasskeys.supported()) {
      passkeyBtn.hidden = false;
      passkeyBtn.addEventListener("click", async function () {
        showError("");
        showStatus("Follow your device’s prompt…");
        passkeyBtn.disabled = true;
        try {
          const payload = await window.ChurpayPasskeys.signIn("super");
          if (!payload?.token) throw new Error("Login failed");
          window.localStorage.setItem(TOKEN_KEY, payload.token);
          window.location.assign(destinationFor(payload.profile));
        } catch (err) {
          showStatus("");
          showError(err?.message || "The passkey did not work. Sign in with your password.");
          passkeyBtn.disabled = false;
        }
      });
    }

    void handlePasswordResetFromUrl(showError, showStatus);
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init, { once: true });
  } else {
    init();
  }
})();
