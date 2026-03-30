import React, { useEffect, useMemo, useState } from "react";
import { Link, Route, Routes, useLocation, useParams } from "react-router-dom";
import MemberPortalPage from "./MemberPortalPage";

const API_BASE = import.meta.env.VITE_API_BASE_URL || "https://api.churpay.com";
const APP_LINK = (import.meta.env.VITE_APP_LINK || "").trim();
const IOS_APP_LINK = (import.meta.env.VITE_IOS_APP_LINK || "").trim() || APP_LINK;
const ANDROID_APP_LINK = (import.meta.env.VITE_ANDROID_APP_LINK || "").trim() || APP_LINK;
const WHATSAPP_NUMBER_DISPLAY = "+27 63 092 8649";
const WHATSAPP_LINK = "https://wa.me/27630928649?text=Hi%20Churpay%2C%20I%20want%20to%20onboard%20my%20church";
const JOB_EMPLOYMENT_TYPE_LABELS = {
  FULL_TIME: "Full-time",
  PART_TIME: "Part-time",
  CONTRACT: "Contract",
  INTERNSHIP: "Internship",
  VOLUNTEER: "Volunteer",
};
const COOKIE_CONSENT_STORAGE_KEY = "churpay.cookie-consent.v1";
const COOKIE_CONSENT_ACCEPTED = "accepted";
const COOKIE_CONSENT_ESSENTIAL_ONLY = "essential_only";
const GA_MEASUREMENT_ID = String(import.meta.env.VITE_GA_MEASUREMENT_ID || "G-6G183QD42S").trim();
const INSTALL_PROMPT_STORAGE_KEY = "churpay.install.dismissed-until.v1";
const INSTALL_PROMPT_DISMISS_MS = 30 * 24 * 60 * 60 * 1000;
const DEFAULT_BOOK_DEMO_TIME_SLOTS = Object.freeze([
  "08:00",
  "08:30",
  "09:00",
  "09:30",
  "10:00",
  "10:30",
  "11:00",
  "11:30",
  "12:00",
  "12:30",
  "13:00",
  "13:30",
  "14:00",
  "14:30",
  "15:00",
  "15:30",
  "16:00",
  "16:30",
  "17:00",
  "17:30",
]);
const ONBOARDING_GROWTH_PLAN_OPTIONS = Object.freeze([
  {
    code: "GROWTH_MONTHLY",
    title: "Growth Monthly",
    price: "R499 / month",
    note: "Flexible monthly billing after trial.",
  },
  {
    code: "GROWTH_ANNUAL",
    title: "Growth Annual",
    price: "R4,990 / year",
    note: "Save R998 compared to monthly billing.",
  },
]);
const LANDING_NAV_SECTIONS = {
  giving: [
    { id: "features", label: "Features" },
    { id: "download", label: "Download" },
    { id: "churches", label: "For Churches" },
  ],
  growth: [
    { id: "features", label: "Features" },
    { id: "pricing", label: "Pricing" },
    { id: "security", label: "Security" },
  ],
};
const HEADER_SCROLL_OFFSET = 84;

function isLandingRoutePath(pathname) {
  const path = String(pathname || "").trim();
  return path === "/" || path === "/growth";
}

function getShellProductForPath(pathname) {
  const path = String(pathname || "").trim();
  if (
    path === "/" ||
    path === "/app" ||
    path.startsWith("/app/") ||
    path === "/members" ||
    path === "/about" ||
    path.startsWith("/g/") ||
    path.startsWith("/l/")
  ) {
    return "giving";
  }
  return "growth";
}

function getLandingNavSections(productId) {
  return LANDING_NAV_SECTIONS[productId] || LANDING_NAV_SECTIONS.growth;
}

function getPageTitleForPath(pathname) {
  const path = String(pathname || "").trim();
  if (path === "/" || path === "/app" || path.startsWith("/app/")) return "Churpay | Giving App";
  if (path === "/growth" || path === "/pricing" || path === "/security") return "Churpay | Church Operating System";
  return "Churpay";
}

function getInstallPromptDismissedUntil() {
  try {
    const raw = Number(window.localStorage.getItem(INSTALL_PROMPT_STORAGE_KEY) || 0);
    return Number.isFinite(raw) ? raw : 0;
  } catch (_err) {
    return 0;
  }
}

function isInstallPromptDismissed() {
  return getInstallPromptDismissedUntil() > Date.now();
}

function persistInstallPromptDismissal() {
  try {
    window.localStorage.setItem(INSTALL_PROMPT_STORAGE_KEY, String(Date.now() + INSTALL_PROMPT_DISMISS_MS));
  } catch (_err) {
    // Best-effort persistence only.
  }
}

function isStandaloneDisplayMode() {
  if (typeof window === "undefined") return false;
  const standaloneMedia = typeof window.matchMedia === "function" && window.matchMedia("(display-mode: standalone)").matches;
  const iosStandalone = window.navigator?.standalone === true;
  return !!standaloneMedia || !!iosStandalone;
}

function isIosSafariBrowser() {
  if (typeof window === "undefined") return false;
  const ua = String(window.navigator?.userAgent || "");
  const isIos = /iphone|ipad|ipod/i.test(ua);
  const isSafari = /safari/i.test(ua) && !/crios|fxios|edgios|opr\//i.test(ua);
  return isIos && isSafari;
}

function parseJsonSafe(raw) {
  if (!raw) return null;
  try {
    return JSON.parse(raw);
  } catch (_err) {
    return null;
  }
}

function todayIsoDate() {
  const now = new Date();
  const year = now.getFullYear();
  const month = String(now.getMonth() + 1).padStart(2, "0");
  const day = String(now.getDate()).padStart(2, "0");
  return `${year}-${month}-${day}`;
}

function looksLikeHtml(raw) {
  const s = String(raw || "").trim().toLowerCase();
  return s.startsWith("<!doctype html") || s.startsWith("<html") || s.startsWith("<head") || s.startsWith("<body");
}

function getStoredCookieConsent() {
  try {
    const value = String(window.localStorage.getItem(COOKIE_CONSENT_STORAGE_KEY) || "").trim();
    if (value === COOKIE_CONSENT_ACCEPTED || value === COOKIE_CONSENT_ESSENTIAL_ONLY) return value;
    return "";
  } catch (_err) {
    return "";
  }
}

function persistCookieConsent(value) {
  const normalized = String(value || "").trim();
  if (normalized !== COOKIE_CONSENT_ACCEPTED && normalized !== COOKIE_CONSENT_ESSENTIAL_ONLY) return;
  try {
    window.localStorage.setItem(COOKIE_CONSENT_STORAGE_KEY, normalized);
    window.localStorage.setItem(`${COOKIE_CONSENT_STORAGE_KEY}.updatedAt`, new Date().toISOString());
  } catch (_err) {
    // Best-effort persistence only.
  }
}

function linkifyText(raw) {
  const text = String(raw || "");
  const re = /(https?:\/\/[^\s]+)/g;
  const parts = [];
  let lastIndex = 0;

  for (;;) {
    const match = re.exec(text);
    if (!match) break;
    const url = match[1];
    const start = match.index;
    const end = start + url.length;

    if (start > lastIndex) parts.push(text.slice(lastIndex, start));
    parts.push(
      <a key={`link-${start}`} href={url} target="_blank" rel="noreferrer">
        {url}
      </a>
    );
    lastIndex = end;
  }

  if (lastIndex < text.length) parts.push(text.slice(lastIndex));
  return parts.length ? parts : text;
}

function renderPlainTextBody(raw) {
  const blocks = String(raw || "")
    .split(/\n\s*\n/g)
    .map((block) => block.trim())
    .filter(Boolean);

  return blocks.map((block, index) => {
    const lines = block
      .split("\n")
      .map((line) => line.trim())
      .filter(Boolean);

    const isList = lines.length > 1 && lines.every((line) => line.startsWith("- "));
    if (isList) {
      return (
        <ul key={`list-${index}`}>
          {lines.map((line, idx) => (
            <li key={`li-${index}-${idx}`}>{linkifyText(line.slice(2).trim())}</li>
          ))}
        </ul>
      );
    }

    return <p key={`p-${index}`}>{linkifyText(block)}</p>;
  });
}

function fileToPayload(file, { label = "Document", maxBytes = 10 * 1024 * 1024 } = {}) {
  return new Promise((resolve, reject) => {
    if (!(file instanceof File) || !file.size) return reject(new Error(`Missing required ${label.toLowerCase()}`));
    if (file.size > maxBytes) {
      return reject(new Error(`${label} must be ${(maxBytes / (1024 * 1024)).toFixed(0)}MB or smaller`));
    }

    const reader = new FileReader();
    reader.onload = () => {
      const dataUrl = typeof reader.result === "string" ? reader.result : "";
      const match = dataUrl.match(/^data:([^;]+);base64,(.+)$/i);
      if (!match) return reject(new Error("Invalid document encoding"));
      return resolve({
        filename: file.name,
        mimeType: match[1],
        base64: match[2],
      });
    };
    reader.onerror = () => reject(new Error("Could not read selected file"));
    reader.readAsDataURL(file);
  });
}

async function fetchLegalDocument(docKey) {
  const key = String(docKey || "").trim().toLowerCase();
  if (!key) throw new Error("Missing legal document key");

  const res = await fetch(`${API_BASE}/api/public/legal-documents/${encodeURIComponent(key)}`, {
    method: "GET",
    cache: "no-store",
  });
  const raw = await res.text();
  const json = parseJsonSafe(raw);
  if (!res.ok) throw new Error(json?.error || `Failed to load legal document (HTTP ${res.status})`);
  if (!json?.data) throw new Error("Invalid legal document response");
  return json.data;
}

function formatEmploymentType(value) {
  const key = String(value || "").trim().toUpperCase();
  if (!key) return "Role";
  return JOB_EMPLOYMENT_TYPE_LABELS[key] || key.replaceAll("_", " ");
}

function formatJobDate(value) {
  if (!value) return "Open";
  const d = new Date(value);
  if (Number.isNaN(d.getTime())) return String(value);
  return d.toLocaleDateString();
}

let googleAnalyticsScriptPromise = null;

function loadGoogleAnalyticsScript(measurementId) {
  if (typeof window === "undefined") return Promise.resolve();
  const id = String(measurementId || "").trim();
  if (!id) return Promise.resolve();
  if (googleAnalyticsScriptPromise) return googleAnalyticsScriptPromise;

  googleAnalyticsScriptPromise = new Promise((resolve, reject) => {
    const src = `https://www.googletagmanager.com/gtag/js?id=${encodeURIComponent(id)}`;
    const existing = document.querySelector(`script[src="${src}"]`);
    if (existing) {
      if (
        existing.dataset.loaded === "true" ||
        typeof window.gtag === "function" ||
        Array.isArray(window.dataLayer)
      ) {
        return resolve();
      }
      existing.addEventListener("load", () => resolve(), { once: true });
      existing.addEventListener("error", () => reject(new Error("Failed to load Google Analytics script.")), { once: true });
      return;
    }

    const script = document.createElement("script");
    script.async = true;
    script.src = src;
    script.dataset.churpayGa = id;
    script.onload = () => {
      script.dataset.loaded = "true";
      resolve();
    };
    script.onerror = () => {
      googleAnalyticsScriptPromise = null;
      reject(new Error("Failed to load Google Analytics script."));
    };
    document.head.appendChild(script);
  });

  return googleAnalyticsScriptPromise;
}

function useAnalyticsIntegrations() {
  const location = useLocation();

  useEffect(() => {
    if (!GA_MEASUREMENT_ID) return () => {};
    let cancelled = false;

    const applyConsent = async () => {
      const consentAccepted = getStoredCookieConsent() === COOKIE_CONSENT_ACCEPTED;

      try {
        await loadGoogleAnalyticsScript(GA_MEASUREMENT_ID);
      } catch (_err) {
        return;
      }
      if (cancelled || typeof window === "undefined") return;

      window.dataLayer = window.dataLayer || [];
      if (typeof window.gtag !== "function") {
        window.gtag = (...args) => {
          window.dataLayer.push(args);
        };
      }

      window.gtag("consent", "update", {
        analytics_storage: consentAccepted ? "granted" : "denied",
        ad_storage: "denied",
        ad_user_data: "denied",
        ad_personalization: "denied",
      });

      if (!consentAccepted) return;

      if (!window.__CHURPAY_GA_BOOTED__) {
        window.gtag("js", new Date());
        window.__CHURPAY_GA_BOOTED__ = true;
      }

      window.__CHURPAY_GA_CONFIGURED_IDS__ = window.__CHURPAY_GA_CONFIGURED_IDS__ || {};
      if (!window.__CHURPAY_GA_CONFIGURED_IDS__[GA_MEASUREMENT_ID]) {
        window.gtag("config", GA_MEASUREMENT_ID, {
          send_page_view: false,
          anonymize_ip: true,
        });
        window.__CHURPAY_GA_CONFIGURED_IDS__[GA_MEASUREMENT_ID] = true;
      }
    };

    applyConsent();
    window.addEventListener("churpay-cookie-consent", applyConsent);
    return () => {
      cancelled = true;
      window.removeEventListener("churpay-cookie-consent", applyConsent);
    };
  }, []);

  useEffect(() => {
    if (!GA_MEASUREMENT_ID) return;
    if (getStoredCookieConsent() !== COOKIE_CONSENT_ACCEPTED) return;
    if (typeof window === "undefined" || typeof window.gtag !== "function") return;

    const pagePath = `${location.pathname}${location.search}${location.hash}`;
    window.gtag("event", "page_view", {
      page_title: document.title || "Churpay",
      page_location: window.location.href,
      page_path: pagePath,
    });
  }, [location.pathname, location.search, location.hash]);

  useEffect(() => {
    const applyConsent = () => {
      if (getStoredCookieConsent() !== COOKIE_CONSENT_ACCEPTED) return;
      // Placeholder: Meta Pixel snippet entry point.
      if (window.__CHURPAY_META_INIT__) return;
      window.__CHURPAY_META_INIT__ = true;
    };
    applyConsent();
    window.addEventListener("churpay-cookie-consent", applyConsent);
    return () => window.removeEventListener("churpay-cookie-consent", applyConsent);
  }, []);
}

function ExternalCta({ href, className, children }) {
  if (!href) {
    return (
      <span className={`${className} is-disabled`} role="link" aria-disabled="true" title="Download link coming soon">
        {children}
      </span>
    );
  }

  return (
    <a href={href} className={className} target="_blank" rel="noreferrer">
      {children}
    </a>
  );
}

const HOME_SCREENSHOT_FALLBACK = "/assets/screenshots/admin-dashboard.png";

function ScreenshotImage({
  src,
  alt,
  fallbackSrc = HOME_SCREENSHOT_FALLBACK,
  className,
  loading = "lazy",
  decoding = "async",
}) {
  const [resolvedSrc, setResolvedSrc] = useState(src || fallbackSrc);

  useEffect(() => {
    setResolvedSrc(src || fallbackSrc);
  }, [src, fallbackSrc]);

  return (
    <img
      src={resolvedSrc || fallbackSrc}
      alt={alt}
      className={className}
      loading={loading}
      decoding={decoding}
      onError={() => {
        if (resolvedSrc !== fallbackSrc) setResolvedSrc(fallbackSrc);
      }}
    />
  );
}

function InstallChurpayPrompt({ stacked }) {
  const location = useLocation();
  const [deferredPromptEvent, setDeferredPromptEvent] = useState(null);
  const [dismissed, setDismissed] = useState(() => isInstallPromptDismissed());
  const [standaloneMode, setStandaloneMode] = useState(() => isStandaloneDisplayMode());
  const [iosGuideOpen, setIosGuideOpen] = useState(false);
  const iosSafari = useMemo(() => isIosSafariBrowser(), []);
  const eligibleRoute =
    location.pathname === "/" || location.pathname.startsWith("/g/") || location.pathname.startsWith("/app/member");
  const isMemberRoute = location.pathname.startsWith("/app/member");
  const showInstallBanner = eligibleRoute && !dismissed && !standaloneMode && (Boolean(deferredPromptEvent) || iosSafari);

  useEffect(() => {
    const onBeforeInstallPrompt = (event) => {
      event.preventDefault();
      setDeferredPromptEvent(event);
    };
    const onAppInstalled = () => {
      setDeferredPromptEvent(null);
      setStandaloneMode(true);
      setIosGuideOpen(false);
    };
    const onDisplayModeChange = () => setStandaloneMode(isStandaloneDisplayMode());
    const media = typeof window.matchMedia === "function" ? window.matchMedia("(display-mode: standalone)") : null;

    window.addEventListener("beforeinstallprompt", onBeforeInstallPrompt);
    window.addEventListener("appinstalled", onAppInstalled);
    if (media) {
      if (typeof media.addEventListener === "function") media.addEventListener("change", onDisplayModeChange);
      else if (typeof media.addListener === "function") media.addListener(onDisplayModeChange);
    }

    return () => {
      window.removeEventListener("beforeinstallprompt", onBeforeInstallPrompt);
      window.removeEventListener("appinstalled", onAppInstalled);
      if (media) {
        if (typeof media.removeEventListener === "function") media.removeEventListener("change", onDisplayModeChange);
        else if (typeof media.removeListener === "function") media.removeListener(onDisplayModeChange);
      }
    };
  }, []);

  useEffect(() => {
    if (!eligibleRoute) setIosGuideOpen(false);
  }, [eligibleRoute]);

  const onDismiss = () => {
    persistInstallPromptDismissal();
    setDismissed(true);
    setIosGuideOpen(false);
  };

  async function onInstallClick() {
    if (deferredPromptEvent) {
      deferredPromptEvent.prompt();
      await deferredPromptEvent.userChoice.catch(() => null);
      setDeferredPromptEvent(null);
      return;
    }
    if (iosSafari) setIosGuideOpen(true);
  }

  if (!showInstallBanner) return null;

  return (
    <>
      <aside className={`install-cta${stacked ? " install-cta--stacked" : ""}`} role="region" aria-label="Install Churpay">
        <div className="install-cta__copy">
          <h4>{isMemberRoute ? "Install Churpay Member App" : "Install Churpay"}</h4>
          <p>
            {isMemberRoute
              ? "Add this to your home screen for app-level access to Give, Church Life and Alerts."
              : "Add Churpay to your home screen for faster giving access."}
          </p>
        </div>
        <div className="install-cta__actions">
          <button type="button" className="btn btn-primary" onClick={onInstallClick}>
            Install Churpay
          </button>
          <button type="button" className="btn btn-ghost" onClick={onDismiss}>
            Not now
          </button>
        </div>
      </aside>

      {iosGuideOpen ? (
        <div className="install-ios-guide" role="dialog" aria-modal="true" aria-label="Install Churpay on iPhone">
          <div className="install-ios-guide__panel">
            <h4>Add Churpay to Home Screen</h4>
            <ol>
              <li>Tap the Share icon in Safari.</li>
              <li>Select Add to Home Screen.</li>
              <li>Tap Add to finish install.</li>
            </ol>
            <div className="install-ios-guide__actions">
              <button type="button" className="btn btn-ghost" onClick={() => setIosGuideOpen(false)}>
                Close
              </button>
              <button type="button" className="btn btn-primary" onClick={onDismiss}>
                Got it
              </button>
            </div>
          </div>
        </div>
      ) : null}
    </>
  );
}

function Layout({ children }) {
  const location = useLocation();
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);
  const [cookieConsent, setCookieConsent] = useState(() => getStoredCookieConsent());
  const [activeHomeSection, setActiveHomeSection] = useState("features");
  const isAppRoute = location.pathname === "/app" || location.pathname.startsWith("/app/");
  const isMemberAppRoute = location.pathname.startsWith("/app/member");
  const isHomeRoute = isLandingRoutePath(location.pathname);
  const activeShellProduct = getShellProductForPath(location.pathname);
  const landingNavSections = useMemo(() => getLandingNavSections(activeShellProduct), [activeShellProduct]);
  const landingNavSectionIds = useMemo(() => landingNavSections.map((item) => item.id), [landingNavSections]);
  const homeNavBasePath = activeShellProduct === "growth" ? "/growth" : "/";
  const shellPrimaryCta = activeShellProduct === "giving"
    ? { to: "/app/member?mode=register", label: "Create Account" }
    : { to: "/onboarding", label: "Start Trial" };

  useEffect(() => {
    setMobileMenuOpen(false);
  }, [location.pathname, location.hash]);

  useEffect(() => {
    if (typeof document === "undefined") return;
    document.title = getPageTitleForPath(location.pathname);
  }, [location.pathname]);

  useEffect(() => {
    const hash = String(location.hash || "").replace(/^#/, "").trim();
    if (!hash) return;

    const timer = window.setTimeout(() => {
      const target = document.getElementById(hash);
      if (!target) return;
      const top = target.getBoundingClientRect().top + window.scrollY - HEADER_SCROLL_OFFSET;
      window.scrollTo({ top: Math.max(top, 0), behavior: "smooth" });
    }, 0);

    return () => window.clearTimeout(timer);
  }, [location.pathname, location.hash]);

  useEffect(() => {
    if (!isHomeRoute) {
      setActiveHomeSection("");
      return;
    }
    const hash = String(location.hash || "").replace(/^#/, "").trim();
    if (landingNavSectionIds.includes(hash)) {
      setActiveHomeSection(hash);
      return;
    }
    setActiveHomeSection(landingNavSectionIds[0] || "");
  }, [isHomeRoute, landingNavSectionIds, location.hash]);

  useEffect(() => {
    if (!isHomeRoute) return;
    if (typeof window === "undefined" || typeof IntersectionObserver === "undefined") return;
    const sections = landingNavSectionIds
      .map((id) => document.getElementById(id))
      .filter(Boolean);
    if (!sections.length) return;

    const observer = new IntersectionObserver(
      (entries) => {
        const visible = entries
          .filter((entry) => entry.isIntersecting)
          .sort((a, b) => a.boundingClientRect.top - b.boundingClientRect.top);
        if (!visible.length) return;
        const next = visible[0]?.target?.id;
        if (next && landingNavSectionIds.includes(next)) setActiveHomeSection(next);
      },
      {
        root: null,
        rootMargin: "-32% 0px -52% 0px",
        threshold: [0.08, 0.2, 0.35],
      }
    );

    sections.forEach((section) => observer.observe(section));
    return () => observer.disconnect();
  }, [isHomeRoute, landingNavSectionIds]);

  const showCookieBanner = !cookieConsent;
  const closeMobileMenu = () => setMobileMenuOpen(false);
  const getHomeNavClassName = (sectionId) => (isHomeRoute && activeHomeSection === sectionId ? "active" : "");
  const onAcceptCookies = () => {
    persistCookieConsent(COOKIE_CONSENT_ACCEPTED);
    setCookieConsent(COOKIE_CONSENT_ACCEPTED);
    window.dispatchEvent(new Event("churpay-cookie-consent"));
  };
  const onRejectNonEssentialCookies = () => {
    persistCookieConsent(COOKIE_CONSENT_ESSENTIAL_ONLY);
    setCookieConsent(COOKIE_CONSENT_ESSENTIAL_ONLY);
    window.dispatchEvent(new Event("churpay-cookie-consent"));
  };

  if (isMemberAppRoute) {
    return (
      <div className="site-shell app-shell">
        <main className="app-shell-main">{children}</main>
        <InstallChurpayPrompt stacked={false} />
      </div>
    );
  }

  return (
    <div className="site-shell">
      <header className={`top-nav${mobileMenuOpen ? " is-open" : ""}`}>
        <div className="top-nav-inner">
          <Link className="brand-link" to="/">
            <img src="/assets/churpay-logo.svg" alt="Churpay" className="brand-logo" />
          </Link>
          <button
            type="button"
            className={`menu-toggle${mobileMenuOpen ? " is-open" : ""}`}
            aria-expanded={mobileMenuOpen}
            aria-controls="topNavPanel"
            aria-label="Toggle navigation"
            onClick={() => setMobileMenuOpen((value) => !value)}
          >
            <span></span>
            <span></span>
            <span></span>
          </button>
          <div id="topNavPanel" className={`top-nav-panel${mobileMenuOpen ? " is-open" : ""}`}>
            <nav className="nav-links">
              {landingNavSections.map((section) => (
                <Link
                  key={section.id}
                  to={`${homeNavBasePath}#${section.id}`}
                  className={getHomeNavClassName(section.id)}
                  onClick={() => {
                    setActiveHomeSection(section.id);
                    closeMobileMenu();
                  }}
                >
                  {section.label}
                </Link>
              ))}
              {activeShellProduct === "giving" ? (
                <Link to="/growth" onClick={closeMobileMenu}>ChurPay Growth</Link>
              ) : (
                <Link to="/" onClick={closeMobileMenu}>ChurPay</Link>
              )}
              <a href="https://api.churpay.com/admin/" onClick={closeMobileMenu}>Login</a>
            </nav>
            <div className="nav-cta-group">
              <Link to={shellPrimaryCta.to} className="btn btn-primary" onClick={closeMobileMenu}>{shellPrimaryCta.label}</Link>
            </div>
          </div>
        </div>
      </header>

      <main>{children}</main>

      <footer className="site-footer">
        <div className="footer-minimal">
          <div className="footer-brand">
            <img src="/assets/churpay-logo.svg" alt="Churpay" className="footer-logo" />
            <p>Giving for members. Operations for churches.</p>
          </div>
          <nav className="footer-links" aria-label="Footer">
            <Link to="/legal/privacy">Privacy</Link>
            <Link to="/legal/terms">Terms</Link>
            <Link to="/security">Security</Link>
            <a href="mailto:support@churpay.com">Support</a>
            <a href="https://api.churpay.com/admin/">Church login</a>
          </nav>
          <p className="footer-copy">© {new Date().getFullYear()} Churpay</p>
        </div>
      </footer>

      <InstallChurpayPrompt stacked={showCookieBanner} />

      {showCookieBanner ? (
        <aside className="cookie-banner" role="region" aria-label="Cookie consent">
          <div className="cookie-banner__content">
            <h4>Cookie consent</h4>
            <p>
              We use essential cookies for security and reliability, plus optional analytics cookies to improve Churpay.
              See our <Link to="/legal/privacy">Privacy Policy</Link> and <Link to="/legal/terms">Terms</Link>.
            </p>
          </div>
          <div className="cookie-banner__actions">
            <button type="button" className="btn btn-ghost" onClick={onRejectNonEssentialCookies}>
              Essential only
            </button>
            <button type="button" className="btn btn-primary" onClick={onAcceptCookies}>
              Accept all
            </button>
          </div>
        </aside>
      ) : null}
    </div>
  );
}

const HOME_SOLUTION_PILLARS = [
  {
    title: "Secure Digital Giving",
    summary: "Keep giving, transaction records, and finance visibility inside one secure workflow instead of stitching payment tools together.",
    bullets: [
      "QR code giving",
      "Online donations",
      "Instant transaction records",
      "Automated fee calculation",
      "Real-time dashboards",
    ],
    image: "/assets/screenshots/admin-dashboard.png",
    imageAlt: "Churpay giving and transactions dashboard",
  },
  {
    title: "Church Life & Attendance",
    summary: "Run services, check-ins, guest capture, and follow-up workflows from one operational layer built for weekly church rhythms.",
    bullets: [
      "Service check-ins",
      "Visitor tracking",
      "Follow-up workflows",
      "Attendance trends",
      "Retention visibility",
    ],
    image: "/assets/screenshots/attendance-tracker.png",
    imageAlt: "Churpay attendance tracker",
  },
  {
    title: "Member & Volunteer Management",
    summary: "Unify member profiles, pastoral context, and ministry coordination so church teams work from the same record system.",
    bullets: [
      "Member profiles",
      "Role-based access control",
      "Small groups and events",
      "Volunteer scheduling",
      "Ministry team coordination",
    ],
    image: "/assets/screenshots/member-profiles-crm.png",
    imageAlt: "Churpay CRM member profile",
  },
];

const HOME_SECURITY_POINTS = [
  "Payments processed by PayFast",
  "Encrypted data in transit",
  "Strict role-based permissions",
  "Full audit logs",
  "Subscription access controls",
  "Secure webhook validation",
];

const HOME_MONEY_FLOW_STEPS = [
  "Member gives via ChurPay",
  "PayFast processes securely",
  "Funds settle to your church bank",
  "Dashboard updates instantly",
];

const HOME_MODULE_RAIL = [
  {
    name: "Overview",
    eyebrow: "Control center",
    copy: "Leadership gets one live control view for giving totals, donor activity, and transactions.",
    signals: ["Month total: R120,512", "Total transactions: 110", "Active donors: 6"],
    meta: ["Today total: R248", "7-day total: R258", "Month trend tracked live"],
    image: "/assets/screenshots/growth-overview.png",
    fallbackImage: "/assets/screenshots/admin-dashboard.png",
    imageAlt: "ChurPay overview dashboard",
  },
  {
    name: "Digital Growth",
    eyebrow: "Growth report",
    copy: "Weekly trend views combine giving, donor growth, and recurring activity in one executive report.",
    signals: ["Giving growth: +100.0%", "This month donors: 9", "Recurring capability: Enabled"],
    meta: ["12-week trend window", "Refresh report on demand", "Month-to-month comparison"],
    image: "/assets/screenshots/digital-growth-report.png",
    fallbackImage: "/assets/screenshots/admin-dashboard.png",
    imageAlt: "ChurPay digital growth report",
  },
  {
    name: "Attendance Tracker",
    eyebrow: "Church life",
    copy: "Track service attendance with adults, youth, children, and first-time guest breakdowns.",
    signals: ["Latest service: 175 attendees", "Average (last 8): 88", "2 services tracked"],
    meta: ["Capture service date and notes", "Auto totals from segments", "Attendance history table"],
    image: "/assets/screenshots/attendance-tracker.png",
    fallbackImage: "/assets/screenshots/attendance-tracker.png",
    imageAlt: "ChurPay attendance tracker",
  },
  {
    name: "Growth Insights",
    eyebrow: "Analytics",
    copy: "Participation and giving movement highlights donor health and first-time behavior quickly.",
    signals: ["Donor participation: 300.0%", "Giving/attendee: R 40,207.33", "First-time visitors: 3"],
    meta: ["12-week participation table", "Trend refresh action", "Cohort retention metrics"],
    image: "/assets/screenshots/growth-insights.png",
    fallbackImage: "/assets/screenshots/admin-dashboard.png",
    imageAlt: "ChurPay growth insights",
  },
  {
    name: "Services & Check-ins",
    eyebrow: "Operations",
    copy: "Create services, publish schedules, and monitor check-ins and apologies across campuses.",
    signals: ["Service publishing controls", "Campus scope support", "Check-ins linked to services"],
    meta: ["Create service workflow", "Status and action controls", "Service history records"],
    image: "/assets/screenshots/services-checkins.png",
    fallbackImage: "/assets/screenshots/attendance-tracker.png",
    imageAlt: "ChurPay services and check-ins",
  },
  {
    name: "Children's Church",
    eyebrow: "Family operations",
    copy: "Run child check-ins, guardian details, pickup flow, and list status from one screen.",
    signals: ["Check-ins and pickups tabs", "Guardian details capture", "Service-scoped child lists"],
    meta: ["Parent lookup", "Walk-in child profile", "Check-in method controls"],
    image: "/assets/screenshots/childrens-church.png",
    fallbackImage: "/assets/screenshots/attendance-tracker.png",
    imageAlt: "ChurPay children's church check-ins",
  },
  {
    name: "Prayer Inbox",
    eyebrow: "Pastoral care",
    copy: "Route prayer requests by care stage and team ownership with tracked assignment actions.",
    signals: ["Care stage filters", "Team assignment actions", "Reopen and route controls"],
    meta: ["Need type filtering", "Assigned carer workflow", "Care team governance"],
    image: "/assets/screenshots/prayer-inbox.png",
    fallbackImage: "/assets/screenshots/member-profiles-crm.png",
    imageAlt: "ChurPay prayer inbox",
  },
  {
    name: "Church Events",
    eyebrow: "Event operations",
    copy: "Publish events with schedule, venue, ticket settings, poster links, and notifications.",
    signals: ["Ticketed event support", "Poster upload / URL", "Notify-on-publish toggle"],
    meta: ["Event status control", "Campus assignment", "Description and ticket pricing"],
    image: "/assets/screenshots/church-events.png",
    fallbackImage: "/assets/screenshots/statements-reconciliation.png",
    imageAlt: "ChurPay church events",
  },
  {
    name: "Volunteers & Rotas",
    eyebrow: "Team governance",
    copy: "Manage ministries, roles, and volunteer schedules with clear active status tracking.",
    signals: ["Ministries: 6", "Roles: 3", "Schedules: 2"],
    meta: ["Create ministry flow", "Campus and status controls", "Volunteer governance table"],
    image: "/assets/screenshots/volunteers-rotas.png",
    fallbackImage: "/assets/screenshots/member-profiles-crm.png",
    imageAlt: "ChurPay volunteers and rotas",
  },
  {
    name: "CRM & Follow-up",
    eyebrow: "Member workflow",
    copy: "Search member profiles, follow-up queues, and import mapping from one CRM workspace.",
    signals: ["17 profiles visible", "Baptism status filter", "CSV/Excel import preview"],
    meta: ["Household-linked profiles", "Follow-up tabs", "Member import mapping"],
    image: "/assets/screenshots/member-profiles-crm.png",
    fallbackImage: "/assets/screenshots/member-profiles-crm.png",
    imageAlt: "ChurPay CRM member profiles",
  },
  {
    name: "Statements",
    eyebrow: "Finance and audit",
    copy: "Generate monthly statements with fund and method reconciliation, then export PDF or CSV.",
    signals: ["Net received: R 120,569.01", "Transactions: 19", "Download CSV and PDFs"],
    meta: ["By-fund breakdown", "By-method breakdown", "Date window control"],
    image: "/assets/screenshots/statements-reconciliation.png",
    fallbackImage: "/assets/screenshots/statements-reconciliation.png",
    imageAlt: "ChurPay statements and reconciliation",
  },
  {
    name: "Funds",
    eyebrow: "Finance setup",
    copy: "Create and manage giving funds with status controls and operational actions.",
    signals: ["Fund code support", "Active/inactive controls", "Create and rename actions"],
    meta: ["Fund governance table", "Created timestamps", "Finance-ready naming"],
    image: "/assets/screenshots/funds.png",
    fallbackImage: "/assets/screenshots/statements-reconciliation.png",
    imageAlt: "ChurPay funds management",
  },
  {
    name: "QR Codes",
    eyebrow: "Giving capture",
    copy: "Generate donation QR codes with payload copy, deep links, and PNG download options.",
    signals: ["Fund-based QR generation", "Copy payload / web link", "Download PNG for service screens"],
    meta: ["QR payload view", "App deep link", "Web giving link"],
    image: "/assets/screenshots/qr-codes.png",
    fallbackImage: "/assets/screenshots/statements-reconciliation.png",
    imageAlt: "ChurPay QR code generation",
  },
];

const GROWTH_MODULE_SPOTLIGHT = HOME_MODULE_RAIL.filter((module) =>
  [
    "Overview",
    "Attendance Tracker",
    "CRM & Follow-up",
    "Statements",
    "Church Events",
    "Volunteers & Rotas",
  ].includes(module.name)
);

const HOME_FAQS = [
  {
    question: "Is our money safe?",
    answer: "Payments are processed by PayFast. ChurPay records transaction metadata and provides a full audit trail for church administrators.",
  },
  {
    question: "Who controls the church account?",
    answer: "Your church controls admin users and permissions through role-based access, so finance and ministry leaders only see what they are authorized to access.",
  },
  {
    question: "Can multiple leaders access ChurPay?",
    answer: "Yes. You can grant access across finance, pastoral, and volunteer teams with scoped permissions and action logs.",
  },
  {
    question: "What happens if we cancel?",
    answer: "You can cancel your subscription and retain exportable records for reconciliation and governance workflows.",
  },
  {
    question: "Do members need to download an app?",
    answer: "Members currently use the ChurPay PWA in testing, and native mobile apps are coming after the testing phase.",
  },
  {
    question: "How quickly can we get started?",
    answer: "Most churches can complete setup within days, including account onboarding, access controls, and first giving collections.",
  },
];

const HOME_PRODUCT_MODES = {
  giving: {
    id: "giving",
    kicker: "Giving App",
    micro: "For members, guests, and fast mobile giving",
    title: "Make church giving feel instant on any phone.",
    lead:
      "ChurPay is the giving app for members and guests: QR giving, recurring donations, saved giving history, and fast fund selection without admin friction.",
    primaryCta: {
      to: "/app",
      label: "Open ChurPay",
    },
    secondaryCta: {
      to: "/app/member?mode=register",
      label: "Create Giving Account",
    },
    trustTags: ["QR Giving", "Recurring", "iOS + Android", "Installable PWA"],
    statusCardLabel: "Giving App Activity",
    statusBadge: "Live",
    statusMetrics: [
      { label: "Sunday Total", value: "R 8.4k" },
      { label: "Recurring", value: "24" },
      { label: "Funds", value: "6" },
    ],
    screenshot: "/images/churpay/churpay-app-02-sign-in.png",
    screenshotAlt: "ChurPay sign in screen shown in iPhone mockup",
  },
  growth: {
    id: "growth",
    kicker: "Church Operating System",
    trustTags: ["Giving", "People", "Operations", "Growth"],
    statusBadge: "Live",
    statusMetrics: [
      { label: "Giving", value: "R 120k" },
      { label: "Attendance", value: "175" },
      { label: "Follow-ups", value: "12" },
    ],
    screenshot: "/assets/screenshots/growth-overview.png",
    screenshotAlt: "ChurPay Growth operating system dashboard preview",
  },
};

const CHURPAY_MARKETING_VIDEO_SRC = "/images/churpay/churpay-ad.mp4";

const CHURPAY_MARKETING_SCREENS = [
  {
    id: "splash",
    flowLabel: "Open ChurPay",
    title: "Splash",
    copy: "Members instantly recognize the app and brand before continuing to give.",
    image: "/images/churpay/churpay-app-01-splash.png",
    alt: "ChurPay splash screen in iPhone mockup showing logo and continue button",
  },
  {
    id: "sign-in",
    flowLabel: "Sign in",
    title: "Sign in",
    copy: "One secure sign in with phone, email, password, and Google.",
    image: "/images/churpay/churpay-app-02-sign-in.png",
    alt: "ChurPay sign in iPhone screen with email or phone and password fields",
  },
  {
    id: "funds",
    flowLabel: "Choose a fund",
    title: "Choose fund",
    copy: "Members choose the right fund inside their church profile in seconds.",
    image: "/images/churpay/churpay-app-03-funds.png",
    alt: "ChurPay giving home iPhone screen with church name and fund selection cards",
  },
  {
    id: "amount",
    flowLabel: "Enter an amount",
    title: "Enter amount",
    copy: "Quick amount chips and simple entry keep giving fast and focused.",
    image: "/images/churpay/churpay-app-04-amount.png",
    alt: "ChurPay amount entry iPhone screen with selected fund and quick amount chips",
  },
  {
    id: "confirm",
    flowLabel: "Confirm payment",
    title: "Confirm payment",
    copy: "Before checkout, members review totals and choose PayFast or recurring options.",
    image: "/images/churpay/churpay-app-05-confirm.png",
    alt: "ChurPay confirm payment iPhone screen with fund, donation total, and PayFast actions",
  },
  {
    id: "cash-saved",
    flowLabel: "Record cash",
    title: "Record cash",
    copy: "Cash collections still become digital records for finance and receipts.",
    image: "/images/churpay/churpay-app-06-cash-saved.png",
    alt: "ChurPay cash saved iPhone screen showing recorded cash receipt details",
  },
];

const CHURPAY_HOW_IT_WORKS = [
  {
    title: "Sign in",
    copy: "Members enter once and continue securely.",
  },
  {
    title: "Choose a fund",
    copy: "Select exactly where the donation should go.",
  },
  {
    title: "Enter an amount",
    copy: "Quick amounts or custom values in one tap.",
  },
  {
    title: "Confirm payment",
    copy: "Review and pay through trusted checkout.",
  },
  {
    title: "Record cash",
    copy: "Capture in-person giving with clean records.",
  },
];

const GIVING_TRUST_POINTS = [
  "Fast mobile giving for members and guests",
  "Recurring gifts, fund selection, and giving history",
  "PayFast checkout with receipts and church records",
];

const GIVING_FAQS = [
  {
    question: "Do members need to download an app?",
    answer: "Members can use ChurPay as an installable web app today, and the site clearly shows iOS and Android availability.",
  },
  {
    question: "Can guests give without a long setup?",
    answer: "Yes. ChurPay is designed for quick member and guest giving with simple fund selection and fast checkout.",
  },
  {
    question: "How does payment security work?",
    answer: "Payments are processed securely by PayFast while ChurPay records the transaction details your church needs.",
  },
  {
    question: "Can churches use QR codes and recurring giving?",
    answer: "Yes. ChurPay supports QR-led giving flows and recurring donations from the same member experience.",
  },
];

const GROWTH_HERO_OPERATIONAL_SIGNALS = [
  {
    label: "Weekly ops",
    value: "Finance, people, services",
  },
  {
    label: "Leadership",
    value: "Pastoral + finance + ministry",
  },
  {
    label: "Onboarding",
    value: "14-day guided trial",
  },
];

const GROWTH_SHOWCASE_LAPTOPS = HOME_MODULE_RAIL.filter((item) =>
  ["Overview", "Attendance Tracker", "Growth Insights", "Services & Check-ins"].includes(item.name)
);

function PhoneMockup({ src, alt, className = "", loading = "lazy", decoding = "async" }) {
  return (
    <figure className={`home-v3-phone-mockup ${className}`.trim()}>
      <img src={src} alt={alt} loading={loading} decoding={decoding} width="2295" height="2869" />
    </figure>
  );
}

function HomePage() {
  const givingMode = HOME_PRODUCT_MODES.giving;
  const heroScreen = CHURPAY_MARKETING_SCREENS.find((screen) => screen.id === "splash") || CHURPAY_MARKETING_SCREENS[0];
  const heroPosterScreen = CHURPAY_MARKETING_SCREENS.find((screen) => screen.id === "sign-in") || CHURPAY_MARKETING_SCREENS[0];
  const heroSignals = [
    { label: "Sign in", value: "Secure member access" },
    { label: "Choose fund", value: "Fast, guided giving" },
    { label: "PayFast", value: "Trusted checkout" },
  ];

  return (
    <div className="home-v3 home-v3-giving">
      <section className="section home-v3-hero home-v3-hero--giving home-scroll-anchor" id="top">
        <span id="download" className="home-v3-anchor-point" aria-hidden="true" />

        <div className="home-v3-hero-copy home-v3-hero-copy--plain home-v3-reveal" style={{ "--home-v3-delay": "40ms" }}>
          <span className="home-v3-kicker">{givingMode.kicker}</span>
          <p className="home-v3-micro">{givingMode.micro}</p>
          <h1>{givingMode.title}</h1>
          <p className="home-v3-lead">{givingMode.lead}</p>
          <div className="home-v3-hero-actions">
            <Link className="btn btn-primary" to={givingMode.primaryCta.to}>{givingMode.primaryCta.label}</Link>
            <Link className="btn btn-ghost" to={givingMode.secondaryCta.to}>{givingMode.secondaryCta.label}</Link>
            <Link className="btn btn-ghost" to="/growth">See ChurPay Growth</Link>
          </div>
          <div className="home-v3-trust-grid">
            {givingMode.trustTags.map((tag) => (
              <span key={tag}>{tag}</span>
            ))}
          </div>
          <p className="home-v3-proof-quote">ChurPay is the clean, mobile-first giving layer. Churches only need to explain one job: open the app and give.</p>
        </div>

        <div className="home-v3-hero-media home-v3-reveal" style={{ "--home-v3-delay": "95ms" }}>
          <div className="home-v3-hero-showcase" aria-label="ChurPay iPhone mockup preview">
            <div className="home-v3-hero-phone-stage">
              <PhoneMockup src={heroScreen.image} alt={heroScreen.alt} loading="eager" className="home-v3-phone-mockup--hero" />
            </div>
            <div className="home-v3-hero-signal-cloud" aria-hidden="true">
              {heroSignals.map((signal) => (
                <div key={signal.label} className="home-v3-hero-signal-chip">
                  <strong>{signal.label}</strong>
                  <span>{signal.value}</span>
                </div>
              ))}
            </div>
          </div>
        </div>
      </section>

      <section className="section home-v3-action-stage home-scroll-anchor" id="features">
        <div className="home-v3-section-head home-v3-reveal" style={{ "--home-v3-delay": "40ms" }}>
          <span className="home-v3-section-index">01</span>
          <h2>See ChurPay in Action</h2>
          <p>A simple, secure giving experience for members and churches.</p>
        </div>

        <article className="home-v3-action-video-banner home-v3-reveal" style={{ "--home-v3-delay": "80ms" }}>
          <figure className="home-v3-action-video-shell">
            <video
              className="home-v3-action-video"
              controls
              muted
              playsInline
              preload="metadata"
              poster={heroPosterScreen.image}
            >
              <source src={CHURPAY_MARKETING_VIDEO_SRC} type="video/mp4" />
              Your browser does not support the ChurPay marketing video.
            </video>
          </figure>
          <p className="home-v3-action-video-note">
            Marketing walkthrough: from login to giving confirmation and recorded cash.
          </p>
        </article>

        <div className="home-v3-action-grid" aria-label="ChurPay product screens">
          {CHURPAY_MARKETING_SCREENS.map((screen, index) => (
            <figure
              key={screen.image}
              className={`home-v3-action-card home-v3-action-card--${index + 1} home-v3-reveal`}
              style={{ "--home-v3-delay": `${index * 70 + 110}ms` }}
            >
              <PhoneMockup src={screen.image} alt={screen.alt} className="home-v3-action-shot" />
              <figcaption className="home-v3-action-copy">
                <span>Flow</span>
                <strong>{screen.flowLabel}</strong>
                <p>{screen.copy}</p>
              </figcaption>
            </figure>
          ))}
        </div>

        <div className="home-v3-how-strip home-v3-reveal" style={{ "--home-v3-delay": "140ms" }}>
          {CHURPAY_HOW_IT_WORKS.map((step, index) => (
            <article key={step.title}>
              <span>{String(index + 1).padStart(2, "0")}</span>
              <strong>{step.title}</strong>
              <p>{step.copy}</p>
            </article>
          ))}
        </div>
      </section>

      <section className="section home-v3-bridge-section home-scroll-anchor" id="churches">
        <div className="home-v3-section-head home-v3-reveal" style={{ "--home-v3-delay": "40ms" }}>
          <span className="home-v3-section-index">02</span>
          <h2>Clear for members. Useful for churches.</h2>
          <p>ChurPay stays focused on giving, while ChurPay Growth handles the heavier operating-system work when you need it.</p>
        </div>
        <div className="home-v3-bridge-layout">
          <article className="home-v3-bridge-card home-v3-reveal" style={{ "--home-v3-delay": "90ms" }}>
            <h3>Why churches start with ChurPay</h3>
            <ul className="home-v3-bridge-list">
              {GIVING_TRUST_POINTS.map((item) => (
                <li key={item}>{item}</li>
              ))}
            </ul>
          </article>
          <article className="home-v3-bridge-card home-v3-bridge-card--accent home-v3-reveal" style={{ "--home-v3-delay": "120ms" }}>
            <span className="home-v3-section-index">Need more than giving?</span>
            <h3>Move to ChurPay Growth for finance, people, attendance, volunteers, and reporting.</h3>
            <p>Keep the giving app clean for members and use Growth when your church team needs the full operating system.</p>
            <div className="home-v3-hero-actions">
              <Link className="btn btn-primary" to="/growth">View ChurPay Growth</Link>
              <Link className="btn btn-ghost" to="/onboarding">Start Growth Trial</Link>
            </div>
          </article>
        </div>
      </section>

      <section className="section home-v3-faq">
        <div className="home-v3-section-head home-v3-reveal" style={{ "--home-v3-delay": "40ms" }}>
          <span className="home-v3-section-index">03</span>
          <h2>Frequently asked questions</h2>
        </div>
        <div className="home-v3-faq-list">
          {GIVING_FAQS.map((faq, index) => (
            <details key={faq.question} className="home-v3-faq-item" open={index === 0}>
              <summary>{faq.question}</summary>
              <p>{faq.answer}</p>
            </details>
          ))}
        </div>
      </section>

      <section className="home-v3-final">
        <div className="section home-v3-final-inner">
          <h2>Ready to launch ChurPay for your church?</h2>
          <div className="home-v3-final-actions">
            <Link to="/app" className="btn btn-primary">Open ChurPay</Link>
            <Link to="/app/member?mode=register" className="btn btn-ghost">Create Giving Account</Link>
          </div>
          <p>One clear giving app for members, guests, and church collections.</p>
        </div>
      </section>

      <aside className="home-v3-mobile-cta" aria-label="Open ChurPay">
        <Link className="btn btn-primary" to="/app">Open ChurPay</Link>
      </aside>
    </div>
  );
}

function GrowthLandingPage() {
  const growthMode = HOME_PRODUCT_MODES.growth;
  const [activeModuleName, setActiveModuleName] = useState(GROWTH_MODULE_SPOTLIGHT[0]?.name || "");
  const activeModule = GROWTH_MODULE_SPOTLIGHT.find((item) => item.name === activeModuleName) || GROWTH_MODULE_SPOTLIGHT[0];

  return (
    <div className="home-v3 home-v3-growth">
      <section className="section home-v3-growth-hero home-scroll-anchor" id="top">
        <div className="home-v3-growth-copy home-v3-reveal" style={{ "--home-v3-delay": "40ms" }}>
          <span className="home-v3-kicker">{growthMode.kicker}</span>
          <p className="home-v3-micro">Built for leaders who need one clear operating system.</p>
          <h1>Run the church from one connected workspace.</h1>
          <p className="home-v3-lead">
            ChurPay Growth gives finance, pastoral, and ministry teams one live system for giving, attendance, member follow-up,
            volunteers, events, and reporting.
          </p>
          <div className="home-v3-hero-actions">
            <Link className="btn btn-primary" to="/onboarding">Start 14-Day Growth Trial</Link>
            <Link className="btn btn-ghost" to="/book-demo">Book a Demo</Link>
            <Link className="btn btn-ghost" to="/">See ChurPay App</Link>
          </div>
          <div className="home-v3-trust-grid">
            {growthMode.trustTags.concat(["Guided onboarding"]).map((tag) => (
              <span key={tag}>{tag}</span>
            ))}
          </div>
          <p className="home-v3-proof-quote home-v3-proof-quote--minimal">
            Members give in ChurPay. Leaders operate in ChurPay Growth. The jobs stay separate and clear.
          </p>
        </div>

        <div className="home-v3-growth-media home-v3-reveal" style={{ "--home-v3-delay": "90ms" }}>
          <article className="home-v3-growth-command">
            <header className="home-v3-growth-command-head">
              <div>
                <p>Leadership command center</p>
                <h2>One view across the church.</h2>
              </div>
              <strong>{growthMode.statusBadge}</strong>
            </header>
            <div className="home-v3-growth-command-grid">
              {growthMode.statusMetrics.map((metric) => (
                <div key={metric.label} className="home-v3-growth-command-metric">
                  <span>{metric.label}</span>
                  <strong>{metric.value}</strong>
                </div>
              ))}
            </div>
            <figure className="home-v3-growth-dashboard home-v3-laptop-shell">
              <div className="home-v3-laptop-screen">
                <ScreenshotImage
                  src={growthMode.screenshot}
                  alt={growthMode.screenshotAlt}
                  className="home-v3-growth-dashboard-image"
                  loading="eager"
                  decoding="async"
                />
              </div>
            </figure>
            <div className="home-v3-growth-signal-grid">
              {GROWTH_HERO_OPERATIONAL_SIGNALS.map((signal) => (
                <article key={signal.label}>
                  <span>{signal.label}</span>
                  <strong>{signal.value}</strong>
                </article>
              ))}
            </div>
          </article>
        </div>
      </section>

      <section className="section home-v3-product-ux home-scroll-anchor" id="features">
        <div className="home-v3-section-head home-v3-reveal" style={{ "--home-v3-delay": "40ms" }}>
          <span className="home-v3-section-index">01</span>
          <h2>See the control center the way leaders actually use it.</h2>
          <p>Overview, attendance, insights, and service operations stay connected inside one church workspace.</p>
        </div>
        <div className="home-v3-laptop-grid">
          {GROWTH_SHOWCASE_LAPTOPS.map((module, index) => (
            <article
              key={module.name}
              className="home-v3-laptop-card home-v3-reveal"
              style={{ "--home-v3-delay": `${index * 70 + 90}ms` }}
            >
              <figure className="home-v3-laptop-shell">
                <div className="home-v3-laptop-screen">
                  <ScreenshotImage
                    src={module.image}
                    fallbackSrc={module.fallbackImage}
                    alt={module.imageAlt}
                    className="home-v3-laptop-image"
                  />
                </div>
              </figure>
              <div className="home-v3-laptop-copy">
                <span>{module.eyebrow}</span>
                <h3>{module.name}</h3>
                <p>{module.copy}</p>
              </div>
            </article>
          ))}
        </div>
      </section>

      <section className="section home-v3-product-ux">
        <div className="home-v3-section-head home-v3-reveal" style={{ "--home-v3-delay": "40ms" }}>
          <span className="home-v3-section-index">02</span>
          <h2>Everything leaders need in one system.</h2>
          <p>Three clear operating layers cover giving, church life, and member coordination without separate tools.</p>
        </div>
        <div className="home-v3-product-grid">
          {HOME_SOLUTION_PILLARS.map((item, index) => (
            <article key={item.title} className="home-v3-product-card home-v3-reveal" style={{ "--home-v3-delay": `${index * 70 + 90}ms` }}>
              <h3>{item.title}</h3>
              <p>{item.summary}</p>
              <ul className="home-v3-bridge-list">
                {item.bullets.slice(0, 3).map((bullet) => (
                  <li key={bullet}>{bullet}</li>
                ))}
              </ul>
            </article>
          ))}
        </div>
      </section>

      <section className="section home-v3-module-lab">
        <div className="home-v3-section-head home-v3-reveal" style={{ "--home-v3-delay": "40ms" }}>
          <span className="home-v3-section-index">03</span>
          <h2>See the operational detail, not just the promise.</h2>
          <p>Focus on the core Growth workflows instead of scanning a long product list.</p>
        </div>
        <div className="home-v3-module-rail home-v3-reveal" style={{ "--home-v3-delay": "90ms" }}>
          {GROWTH_MODULE_SPOTLIGHT.map((module) => {
            const isActive = module.name === activeModule.name;
            return (
              <button
                key={module.name}
                type="button"
                className={`home-v3-module-pill${isActive ? " is-active" : ""}`}
                onClick={() => setActiveModuleName(module.name)}
              >
                {module.name}
              </button>
            );
          })}
        </div>
        <article className="home-v3-module-board home-v3-reveal" style={{ "--home-v3-delay": "115ms" }}>
          <div className="home-v3-module-copy">
            <p className="home-v3-module-eyebrow">{activeModule.eyebrow}</p>
            <h3>{activeModule.name}</h3>
            <p>{activeModule.copy}</p>
            <ul className="home-v3-module-signals">
              {activeModule.signals.map((signal) => (
                <li key={signal}>{signal}</li>
              ))}
            </ul>
          </div>
          <figure className="home-v3-module-snapshot">
            <ScreenshotImage
              src={activeModule.image}
              fallbackSrc={activeModule.fallbackImage}
              alt={activeModule.imageAlt}
            />
            <figcaption>
              {activeModule.meta.map((item) => (
                <span key={item}>{item}</span>
              ))}
            </figcaption>
          </figure>
        </article>
      </section>

      <section className="home-v3-security home-scroll-anchor" id="security">
        <div className="section home-v3-security-wrap">
          <div className="home-v3-section-head home-v3-section-head--light home-v3-reveal" style={{ "--home-v3-delay": "40ms" }}>
            <span className="home-v3-section-index">04</span>
            <h2>Security, payments, and governance stay connected.</h2>
            <p>Growth only works when permissions, audit history, and money movement stay inside the same system.</p>
          </div>
          <div className="home-v3-security-layout">
            <ul className="home-v3-security-list home-v3-reveal" style={{ "--home-v3-delay": "90ms" }}>
              {HOME_SECURITY_POINTS.map((item) => (
                <li key={item}>{item}</li>
              ))}
            </ul>
            <ol className="home-v3-money-rail home-v3-reveal" style={{ "--home-v3-delay": "120ms" }}>
              {HOME_MONEY_FLOW_STEPS.map((step, index) => (
                <li key={step}>
                  <span>{String(index + 1).padStart(2, "0")}</span>
                  <p>{step}</p>
                </li>
              ))}
            </ol>
          </div>
        </div>
      </section>

      <section className="section home-v3-pricing home-scroll-anchor" id="pricing">
        <div className="home-v3-section-head home-v3-reveal" style={{ "--home-v3-delay": "40ms" }}>
          <span className="home-v3-section-index">05</span>
          <h2>Simple pricing for church growth operations.</h2>
          <p>Start with a Growth trial, then move to one predictable plan.</p>
        </div>
        <div className="home-v3-pricing-grid">
          <article className="home-v3-pricing-tile">
            <h3>Platform Fees</h3>
            <p>R2.50 + 0.75% per transaction</p>
          </article>
          <article className="home-v3-pricing-tile home-v3-pricing-tile--featured">
            <h3>Growth Subscription</h3>
            <p>14-day growth trial</p>
            <span>Then choose R499/month or R4,990/year</span>
          </article>
          <article className="home-v3-pricing-tile">
            <h3>PayFast Fees</h3>
            <p>Processed separately by PayFast.</p>
          </article>
        </div>
        <div className="home-v3-pricing-actions">
          <Link to="/onboarding" className="btn btn-primary">Start 14-Day Growth Trial</Link>
          <p>No long-term contracts.</p>
        </div>
      </section>

      <section className="section home-v3-faq">
        <div className="home-v3-section-head home-v3-reveal" style={{ "--home-v3-delay": "40ms" }}>
          <span className="home-v3-section-index">06</span>
          <h2>Frequently asked questions</h2>
        </div>
        <div className="home-v3-faq-list">
          {HOME_FAQS.map((faq, index) => (
            <details key={faq.question} className="home-v3-faq-item" open={index === 0}>
              <summary>{faq.question}</summary>
              <p>{faq.answer}</p>
            </details>
          ))}
        </div>
      </section>

      <section className="home-v3-final">
        <div className="section home-v3-final-inner">
          <h2>Ready to run your church on one operating system?</h2>
          <div className="home-v3-final-actions">
            <Link to="/onboarding" className="btn btn-primary">Start 14-Day Growth Trial</Link>
            <Link to="/book-demo" className="btn btn-ghost">Book a Demo</Link>
          </div>
          <p>One platform. Clear governance. Real growth visibility.</p>
        </div>
      </section>

      <aside className="home-v3-mobile-cta" aria-label="Start 14-day growth trial">
        <Link className="btn btn-primary" to="/onboarding">Start 14-Day Growth Trial</Link>
      </aside>
    </div>
  );
}

function AppHubPage() {
  return (
    <section className="section page">
      <h1>ChurPay Products</h1>
      <p className="lead">Choose between ChurPay for giving and ChurPay Growth for church operations.</p>
      <div className="grid-2">
        <article className="card">
          <h3>ChurPay</h3>
          <p>Giving app for members and guests to donate, manage recurring plans, and view giving history on iOS and Android.</p>
          <div className="member-portal__actions">
            <Link to="/app/member" className="btn btn-primary">Open ChurPay</Link>
            <Link to="/app/member?tab=churchLife" className="btn btn-ghost">Open Church Life</Link>
            <Link to="/app/member?mode=register" className="btn btn-ghost">Create Giving Account</Link>
          </div>
        </article>
        <article className="card">
          <h3>ChurPay Growth</h3>
          <p>Church operating system for leaders managing finance, people, attendance, reports, onboarding, and settings.</p>
          <a href="https://api.churpay.com/admin/" className="btn btn-primary">Open ChurPay Growth</a>
        </article>
      </div>
      <div className="home-v3-app-marketing home-v3-app-marketing--embedded">
        <div className="home-v3-section-head">
          <span className="home-v3-section-index">ChurPay App</span>
          <h2>Available on iOS and Android.</h2>
          <p>Use this page to market the real ChurPay mobile journey with the promo video and live product screens.</p>
        </div>
        <div className="home-v3-app-marketing-layout">
          <article className="home-v3-app-video-card">
            <div className="home-v3-app-video-copy">
              <p className="home-v3-app-video-kicker">Mobile giving marketing</p>
              <h3>Show members exactly how giving works.</h3>
              <p>
                From splash to sign in, fund selection, amount entry, PayFast checkout, and cash receipts, ChurPay is built for clear mobile giving.
              </p>
              <div className="home-v3-app-platforms" aria-label="Supported platforms">
                <span>iOS</span>
                <span>Android</span>
              </div>
              <div className="store-buttons home-v3-store-buttons">
                <ExternalCta href={IOS_APP_LINK} className="store-btn">
                  <span className="store-icon" aria-hidden="true">iOS</span>
                  <span>
                    <strong>Download on the</strong>
                    <small>App Store</small>
                  </span>
                </ExternalCta>
                <ExternalCta href={ANDROID_APP_LINK} className="store-btn">
                  <span className="store-icon" aria-hidden="true">▶</span>
                  <span>
                    <strong>Get it on</strong>
                    <small>Google Play</small>
                  </span>
                </ExternalCta>
              </div>
            </div>
            <figure className="home-v3-app-video-shell">
              <video
                className="home-v3-app-video"
                controls
                autoPlay
                muted
                loop
                playsInline
                preload="metadata"
                poster="/images/churpay/churpay-app-03-funds.png"
              >
                <source src={CHURPAY_MARKETING_VIDEO_SRC} type="video/mp4" />
                Your browser does not support the ChurPay marketing video.
              </video>
            </figure>
          </article>
          <div className="home-v3-app-screen-grid">
            {CHURPAY_MARKETING_SCREENS.map((screen) => (
              <figure key={screen.image} className="home-v3-app-screen-card">
                <div className="home-v3-app-screen-frame">
                  <img src={screen.image} alt={screen.alt} loading="lazy" decoding="async" />
                </div>
                <figcaption>
                  <strong>{screen.title}</strong>
                  <span>{screen.copy}</span>
                </figcaption>
              </figure>
            ))}
          </div>
        </div>
      </div>
      <p className="form-hint" style={{ marginTop: "12px" }}>
        Tip: install this app to your home screen for full-screen access.
      </p>
    </section>
  );
}

function ChurchesPage() {
  return (
    <section className="section page">
      <h1>For Churches</h1>
      <p className="lead">From onboarding to reconciliation, Churpay gives your team full control with less admin work.</p>
      <div className="grid-2">
        <article className="card">
          <h3>1. Onboard your church</h3>
          <p>Create your profile, get a unique join code, and assign your admin team.</p>
        </article>
        <article className="card">
          <h3>2. Create your funds</h3>
          <p>Set up Tithe, Offering, Building projects, and any campaign-specific collection funds.</p>
        </article>
        <article className="card">
          <h3>3. Generate QR codes</h3>
          <p>Create QR codes per fund and share on screens, posters, and WhatsApp groups.</p>
        </article>
        <article className="card">
          <h3>4. Track performance</h3>
          <p>View transactions by fund/date and export CSV for finance and audit workflows.</p>
        </article>
      </div>
      <div className="cta-inline">
        <Link to="/onboarding" className="btn btn-primary">Start church onboarding</Link>
      </div>
    </section>
  );
}

function ChurchOnboardingPage() {
  const location = useLocation();
  const [submitting, setSubmitting] = useState(false);
  const [status, setStatus] = useState({ type: "", message: "", requestId: "" });
  const [trackId, setTrackId] = useState("");
  const [tracking, setTracking] = useState(false);
  const [trackedRequest, setTrackedRequest] = useState(null);
  const [trackError, setTrackError] = useState("");
  const [verifyStatus, setVerifyStatus] = useState({ type: "", message: "" });
  const [verifyCode, setVerifyCode] = useState("");
  const [verifying, setVerifying] = useState(false);
  const [resendingVerification, setResendingVerification] = useState(false);
  const [verificationContext, setVerificationContext] = useState({
    requestId: "",
    email: "",
    expiresAt: "",
    provider: "",
  });
  const [churchName, setChurchName] = useState("");
  const [requestedJoinCode, setRequestedJoinCode] = useState("");
  const [joinCodeLoading, setJoinCodeLoading] = useState(false);
  const [joinCodeError, setJoinCodeError] = useState("");
  const [adminFullName, setAdminFullName] = useState("");
  const [adminPhone, setAdminPhone] = useState("");
  const [adminEmail, setAdminEmail] = useState("");
  const [adminEmailConfirm, setAdminEmailConfirm] = useState("");
  const [adminPassword, setAdminPassword] = useState("");
  const [adminPasswordConfirm, setAdminPasswordConfirm] = useState("");
  const [subscriptionPlanCode, setSubscriptionPlanCode] = useState("GROWTH_MONTHLY");
  const [activatePayments, setActivatePayments] = useState(false);
  const [payfastMerchantId, setPayfastMerchantId] = useState("");
  const [payfastMerchantKey, setPayfastMerchantKey] = useState("");
  const [payfastPassphrase, setPayfastPassphrase] = useState("");
  const [acceptTerms, setAcceptTerms] = useState(false);
  const [acceptCookies, setAcceptCookies] = useState(false);
  const [payfastFeesDoc, setPayfastFeesDoc] = useState(null);

  useEffect(() => {
    let alive = true;
    fetchLegalDocument("payfast_fees")
      .then((doc) => {
        if (alive) setPayfastFeesDoc(doc);
      })
      .catch(() => {
        if (alive) setPayfastFeesDoc(null);
      });

    return () => {
      alive = false;
    };
  }, []);

  useEffect(() => {
    const normalizedChurchName = churchName.trim();
    if (!normalizedChurchName) {
      setRequestedJoinCode("");
      setJoinCodeError("");
      return;
    }

    let active = true;
    const timerId = window.setTimeout(async () => {
      setJoinCodeLoading(true);
      setJoinCodeError("");
      try {
        const response = await fetch(
          `${API_BASE}/api/public/church-onboarding/join-code-suggestion?churchName=${encodeURIComponent(normalizedChurchName)}`,
          { method: "GET", cache: "no-store" }
        );
        const raw = await response.text();
        const json = parseJsonSafe(raw);
        if (!response.ok) throw new Error(json?.error || "Could not generate join code");

        if (active) {
          setRequestedJoinCode(String(json?.data?.suggestedJoinCode || ""));
        }
      } catch (err) {
        if (active) {
          setRequestedJoinCode("");
          setJoinCodeError(err?.message || "Could not generate join code right now");
        }
      } finally {
        if (active) setJoinCodeLoading(false);
      }
    }, 250);

    return () => {
      active = false;
      window.clearTimeout(timerId);
    };
  }, [churchName]);

  async function onSubmit(event) {
    event.preventDefault();
    const formEl = event.currentTarget;
    const form = new FormData(formEl);

    const normalizedChurchName = churchName.trim();
    const normalizedJoinCode = requestedJoinCode.trim();
    const normalizedAdminFullName = adminFullName.trim();
    const normalizedAdminPhone = adminPhone.trim();
    const normalizedAdminEmail = adminEmail.trim().toLowerCase();
    const normalizedAdminEmailConfirm = adminEmailConfirm.trim().toLowerCase();
    const normalizedSubscriptionPlanCode = subscriptionPlanCode === "GROWTH_ANNUAL" ? "GROWTH_ANNUAL" : "GROWTH_MONTHLY";
    const normalizedPayfastMerchantId = payfastMerchantId.trim();
    const normalizedPayfastMerchantKey = payfastMerchantKey.trim();
    const normalizedPayfastPassphrase = payfastPassphrase.trim();
    const cipcDocument = form.get("cipcDocument");

    if (!normalizedChurchName || !normalizedAdminFullName || !normalizedAdminPhone || !normalizedAdminEmail) {
      setStatus({ type: "error", message: "Complete all required onboarding fields.", requestId: "" });
      return;
    }
    if (!normalizedJoinCode) {
      setStatus({ type: "error", message: "Generated join code is required.", requestId: "" });
      return;
    }
    if (normalizedAdminEmail !== normalizedAdminEmailConfirm) {
      setStatus({ type: "error", message: "Admin email confirmation does not match.", requestId: "" });
      return;
    }
    if (!adminPassword || adminPassword.length < 8) {
      setStatus({ type: "error", message: "Admin password must be at least 8 characters.", requestId: "" });
      return;
    }
    if (adminPassword !== adminPasswordConfirm) {
      setStatus({ type: "error", message: "Admin password confirmation does not match.", requestId: "" });
      return;
    }
    if (activatePayments && (!normalizedPayfastMerchantId || !normalizedPayfastMerchantKey)) {
      setStatus({
        type: "error",
        message: "PayFast merchant ID and merchant key are required when activation is enabled.",
        requestId: "",
      });
      return;
    }
    if (!acceptTerms) {
      setStatus({ type: "error", message: "You must accept the Terms and Conditions to submit onboarding.", requestId: "" });
      return;
    }
    if (!acceptCookies) {
      setStatus({ type: "error", message: "You must accept cookie consent to submit onboarding.", requestId: "" });
      return;
    }

    if (!(cipcDocument instanceof File) || !cipcDocument.size) {
      setStatus({ type: "error", message: "Upload your CIPC document.", requestId: "" });
      return;
    }

    setSubmitting(true);
    setStatus({ type: "", message: "", requestId: "" });
    setTrackedRequest(null);
    setTrackError("");

    try {
      const cipcPayload = await fileToPayload(cipcDocument, { label: "CIPC document" });

      const payload = {
        churchName: normalizedChurchName,
        requestedJoinCode: normalizedJoinCode,
        adminFullName: normalizedAdminFullName,
        adminPhone: normalizedAdminPhone,
        adminEmail: normalizedAdminEmail,
        adminEmailConfirm: normalizedAdminEmailConfirm,
        adminPassword,
        adminPasswordConfirm,
        subscriptionPlanCode: normalizedSubscriptionPlanCode,
        acceptTerms: true,
        acceptCookies: true,
        activatePayments,
        payfastMerchantId: normalizedPayfastMerchantId,
        payfastMerchantKey: normalizedPayfastMerchantKey,
        payfastPassphrase: normalizedPayfastPassphrase,
        cipcDocument: cipcPayload,
      };

      const response = await fetch(`${API_BASE}/api/public/church-onboarding`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      const raw = await response.text();
      const json = parseJsonSafe(raw);
      if (!response.ok) {
        if (!json && looksLikeHtml(raw)) {
          throw new Error(
            `Could not submit onboarding request (HTTP ${response.status}). ` +
              "The server returned HTML instead of JSON (often upload too large or proxy error)."
          );
        }
        throw new Error(json?.error || `Could not submit onboarding request (HTTP ${response.status})`);
      }
      if (!json) {
        throw new Error("Unexpected response from server. Please retry.");
      }

      const requestId = String(json?.data?.id || "");
      const verificationEmail = String(json?.data?.adminEmail || normalizedAdminEmail || "").trim().toLowerCase();
      const verificationExpiresAt = String(json?.meta?.verification?.expiresAt || "");
      const verificationProvider = String(json?.meta?.verification?.provider || "").trim().toLowerCase();
      setStatus({
        type: "success",
        message: "Onboarding submitted. Verify admin email to move this request into review.",
        requestId,
      });
      setTrackId(requestId);
      setVerificationContext({
        requestId,
        email: verificationEmail,
        expiresAt: verificationExpiresAt,
        provider: verificationProvider,
      });
      setVerifyCode("");
      setVerifyStatus({
        type: verificationProvider === "log" ? "error" : "success",
        message:
          verificationProvider === "log"
            ? "Email delivery is not configured yet, so we could not send your verification code. Please contact support and try resending once email delivery is enabled."
            : verificationEmail
            ? `Verification code sent to ${verificationEmail}. Check your inbox/spam folder.`
            : "Verification code sent to admin email. Check your inbox/spam folder.",
      });
      // Don't access SyntheticEvent fields after awaits; hold DOM element ref.
      if (formEl && typeof formEl.reset === "function") formEl.reset();
      setChurchName("");
      setRequestedJoinCode("");
      setJoinCodeError("");
      setAdminFullName("");
      setAdminPhone("");
      setAdminEmail("");
      setAdminEmailConfirm("");
      setAdminPassword("");
      setAdminPasswordConfirm("");
      setSubscriptionPlanCode("GROWTH_MONTHLY");
      setActivatePayments(false);
      setPayfastMerchantId("");
      setPayfastMerchantKey("");
      setPayfastPassphrase("");
      setAcceptTerms(false);
      setAcceptCookies(false);
    } catch (err) {
      setStatus({
        type: "error",
        message: err?.message || "Onboarding submission failed",
        requestId: "",
      });
    } finally {
      setSubmitting(false);
    }
  }

  async function onTrackStatus(event) {
    event.preventDefault();
    const requestId = trackId.trim();
    if (!requestId) {
      setTrackError("Enter your onboarding request ID.");
      setTrackedRequest(null);
      return;
    }

    setTracking(true);
    setTrackError("");
    setTrackedRequest(null);

    try {
      const response = await fetch(`${API_BASE}/api/public/church-onboarding/${encodeURIComponent(requestId)}`, {
        method: "GET",
        cache: "no-store",
      });
      const raw = await response.text();
      const json = parseJsonSafe(raw);
      if (!response.ok) throw new Error(json?.error || "Could not fetch request status");

      setTrackedRequest(json?.data || null);
      if (json?.data?.id) {
        setVerificationContext((prev) => ({
          requestId: String(json.data.id || prev.requestId || ""),
          email: String(json.data.adminEmail || prev.email || "").trim().toLowerCase(),
          expiresAt: String(prev.expiresAt || ""),
          provider: String(prev.provider || ""),
        }));
      }
    } catch (err) {
      setTrackError(err?.message || "Status lookup failed");
    } finally {
      setTracking(false);
    }
  }

  async function verifyAdminEmail({ requestId, email, code, token }) {
    const response = await fetch(`${API_BASE}/api/public/church-onboarding/${encodeURIComponent(requestId)}/verify-email`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        email,
        code,
        token,
      }),
    });
    const raw = await response.text();
    const json = parseJsonSafe(raw);
    if (!response.ok) throw new Error(json?.error || "Could not verify admin email");
    return json;
  }

  async function onVerifyCode(event) {
    if (event?.preventDefault) event.preventDefault();
    const requestId = verificationContext.requestId.trim();
    const email = verificationContext.email.trim().toLowerCase();
    const code = verifyCode.trim();

    if (!requestId) {
      setVerifyStatus({ type: "error", message: "Onboarding request ID is required for verification." });
      return;
    }
    if (!email) {
      setVerifyStatus({ type: "error", message: "Admin email is required for verification." });
      return;
    }
    if (!code) {
      setVerifyStatus({ type: "error", message: "Enter the verification code sent to your email." });
      return;
    }

    setVerifying(true);
    setVerifyStatus({ type: "", message: "" });
    try {
      const json = await verifyAdminEmail({ requestId, email, code, token: "" });
      const payload = json?.data || null;
      setTrackedRequest((prev) => ({
        ...(prev || {}),
        ...(payload || {}),
      }));
      setVerifyStatus({
        type: "success",
        message: json?.alreadyVerified ? "Admin email is already verified." : "Admin email verified successfully.",
      });
    } catch (err) {
      setVerifyStatus({ type: "error", message: err?.message || "Email verification failed" });
    } finally {
      setVerifying(false);
    }
  }

  async function onResendVerification() {
    const requestId = verificationContext.requestId.trim();
    const email = verificationContext.email.trim().toLowerCase();
    if (!requestId) {
      setVerifyStatus({ type: "error", message: "Onboarding request ID is required before resending." });
      return;
    }
    if (!email) {
      setVerifyStatus({ type: "error", message: "Admin email is required before resending." });
      return;
    }

    setResendingVerification(true);
    setVerifyStatus({ type: "", message: "" });
    try {
      const response = await fetch(`${API_BASE}/api/public/church-onboarding/${encodeURIComponent(requestId)}/resend-verification`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ email }),
      });
      const raw = await response.text();
      const json = parseJsonSafe(raw);
      if (!response.ok) throw new Error(json?.error || "Could not resend verification email");

      setVerificationContext((prev) => ({
        ...prev,
        expiresAt: String(json?.data?.expiresAt || prev.expiresAt || ""),
        provider: String(json?.meta?.provider || prev.provider || ""),
      }));
      setVerifyStatus({
        type: String(json?.meta?.provider || "").trim().toLowerCase() === "log" ? "error" : "success",
        message:
          String(json?.meta?.provider || "").trim().toLowerCase() === "log"
            ? "Email delivery is not configured yet, so we could not send a verification email. Please contact support and try again later."
            : "Verification email sent again. Check your inbox/spam folder.",
      });
    } catch (err) {
      setVerifyStatus({ type: "error", message: err?.message || "Resend failed" });
    } finally {
      setResendingVerification(false);
    }
  }

  useEffect(() => {
    const params = new URLSearchParams(location.search || "");
    const requestId = (params.get("requestId") || "").trim();
    const email = (params.get("email") || "").trim().toLowerCase();
    const token = (params.get("token") || "").trim();
    if (!requestId || !token) return;

    setTrackId(requestId);
    setVerificationContext((prev) => ({
      requestId,
      email: email || prev.email || "",
      expiresAt: prev.expiresAt || "",
      provider: prev.provider || "",
    }));

    let active = true;
    setVerifying(true);
    setVerifyStatus({ type: "", message: "" });

    verifyAdminEmail({ requestId, email, code: "", token })
      .then((json) => {
        if (!active) return;
        const payload = json?.data || null;
        if (payload) setTrackedRequest((prev) => ({ ...(prev || {}), ...payload }));
        setVerifyStatus({
          type: "success",
          message: json?.alreadyVerified
            ? "Admin email was already verified."
            : "Admin email verified from your secure link.",
        });
      })
      .catch((err) => {
        if (!active) return;
        setVerifyStatus({ type: "error", message: err?.message || "Could not verify email from link" });
      })
      .finally(() => {
        if (active) setVerifying(false);
      });

    return () => {
      active = false;
    };
  }, [location.search]);

  const verificationStatus = String(trackedRequest?.verificationStatus || "").toLowerCase();

  return (
    <section className="section page">
      <h1>Church Onboarding</h1>
      <p className="lead">Submit verification documents and we will review your church profile for approval.</p>
      <div className="grid-2">
        <form className="card form onboarding-form" onSubmit={onSubmit}>
          <label>
            Church name
            <input name="churchName" type="text" required value={churchName} onChange={(event) => setChurchName(event.target.value)} />
          </label>
          <label>
            Generated join code
            <input
              name="requestedJoinCode"
              type="text"
              value={requestedJoinCode}
              readOnly
              required
              placeholder={joinCodeLoading ? "Generating..." : "Auto-generated from church name"}
            />
          </label>
          {joinCodeError ? <p className="form-status error">{joinCodeError}</p> : null}
          <label>
            Admin full name
            <input name="adminFullName" type="text" required value={adminFullName} onChange={(event) => setAdminFullName(event.target.value)} />
          </label>
          <label>
            Admin phone number
            <input name="adminPhone" type="text" required value={adminPhone} onChange={(event) => setAdminPhone(event.target.value)} />
          </label>
          <label>
            Admin email
            <input name="adminEmail" type="email" required value={adminEmail} onChange={(event) => setAdminEmail(event.target.value)} />
          </label>
          <label>
            Confirm admin email
            <input
              name="adminEmailConfirm"
              type="email"
              required
              value={adminEmailConfirm}
              onChange={(event) => setAdminEmailConfirm(event.target.value)}
            />
          </label>
          <label>
            Admin password
            <input
              name="adminPassword"
              type="password"
              minLength={8}
              required
              value={adminPassword}
              onChange={(event) => setAdminPassword(event.target.value)}
            />
          </label>
          <label>
            Confirm admin password
            <input
              name="adminPasswordConfirm"
              type="password"
              minLength={8}
              required
              value={adminPasswordConfirm}
              onChange={(event) => setAdminPasswordConfirm(event.target.value)}
            />
          </label>
          <div className="inline-callout">
            <h4>Choose your Growth plan after trial</h4>
            <p className="form-hint">Start with a free 14-day trial, then continue on monthly or annual billing.</p>
            <div className="onboarding-plan-grid">
              {ONBOARDING_GROWTH_PLAN_OPTIONS.map((plan) => {
                const checked = subscriptionPlanCode === plan.code;
                return (
                  <label key={plan.code} className={`onboarding-plan-option${checked ? " active" : ""}`}>
                    <input
                      type="radio"
                      name="subscriptionPlanCode"
                      value={plan.code}
                      checked={checked}
                      onChange={() => setSubscriptionPlanCode(plan.code)}
                    />
                    <span className="onboarding-plan-title">{plan.title}</span>
                    <strong className="onboarding-plan-price">{plan.price}</strong>
                    <span className="onboarding-plan-note">{plan.note}</span>
                  </label>
                );
              })}
            </div>
          </div>
          <div className="inline-callout">
            <h4>Activate payments (Powered by PayFast)</h4>
            <p className="form-hint">
              Create your merchant account first:{" "}
              <a href="https://payfast.io/za/sign-up" target="_blank" rel="noreferrer">PayFast sign up</a>.
            </p>
            <label className="terms-check">
              <input
                type="checkbox"
                checked={activatePayments}
                onChange={(event) => setActivatePayments(!!event.target.checked)}
              />
              <span>
                Enable church-level PayFast activation during onboarding.
              </span>
            </label>
            {activatePayments ? (
              <div className="form-grid">
                <label>
                  PayFast merchant ID
                  <input
                    type="text"
                    required
                    value={payfastMerchantId}
                    onChange={(event) => setPayfastMerchantId(event.target.value)}
                    placeholder="Provided in your PayFast dashboard"
                  />
                </label>
                <label>
                  PayFast merchant key
                  <input
                    type="password"
                    required
                    autoComplete="new-password"
                    value={payfastMerchantKey}
                    onChange={(event) => setPayfastMerchantKey(event.target.value)}
                    placeholder="Provided in your PayFast dashboard"
                  />
                </label>
                <label>
                  PayFast passphrase (optional)
                  <input
                    type="password"
                    autoComplete="new-password"
                    value={payfastPassphrase}
                    onChange={(event) => setPayfastPassphrase(event.target.value)}
                    placeholder="Only if configured on PayFast"
                  />
                </label>
              </div>
            ) : null}
            <p className="form-hint">
              Donor funds still settle directly into your church PayFast account. Churpay remains non-custodial.
            </p>
          </div>
          <label>
            CIPC document (PDF/JPG/PNG/WEBP)
            <input name="cipcDocument" type="file" accept=".pdf,image/jpeg,image/png,image/webp" required />
          </label>

          <div className="inline-callout notice">
            <h4>PayFast fees on payouts</h4>
            {payfastFeesDoc?.body ? renderPlainTextBody(payfastFeesDoc.body) : (
              <p className="form-hint">
                PayFast charges transaction fees and payout/withdrawal fees. Churches are responsible for PayFast fees.
                See: <a href="https://payfast.io/fees" target="_blank" rel="noreferrer">https://payfast.io/fees</a>
              </p>
            )}
          </div>

          <label className="terms-check">
            <input
              type="checkbox"
              checked={acceptTerms}
              onChange={(event) => setAcceptTerms(!!event.target.checked)}
              required
            />
            <span>
              I agree to the{" "}
              <a href="/legal/terms" target="_blank" rel="noreferrer">Terms and Conditions</a>.
            </span>
          </label>
          <label className="terms-check">
            <input
              type="checkbox"
              checked={acceptCookies}
              onChange={(event) => setAcceptCookies(!!event.target.checked)}
              required
            />
            <span>
              I agree to cookie consent and the{" "}
              <a href="/legal/privacy" target="_blank" rel="noreferrer">Privacy Policy</a>.
            </span>
          </label>
          <p className="form-hint">
            All onboarding requests are reviewed as <strong>pending</strong> before approval. Your admin login is activated only
            after approval and verified email confirmation.
          </p>
          <button type="submit" className="btn btn-primary" disabled={submitting || joinCodeLoading}>
            {submitting ? "Submitting..." : "Submit onboarding"}
          </button>
          {status.message ? <p className={`form-status ${status.type}`}>{status.message}</p> : null}
          {status.requestId ? <p className="form-hint">Request ID: <code>{status.requestId}</code></p> : null}

          {verificationContext.requestId ? (
            <div className="verification-box">
              <h4>Verify admin email</h4>
              <p className="form-hint">
                Enter the code sent to <strong>{verificationContext.email || "your admin email"}</strong>.
              </p>
              {verificationContext.expiresAt ? (
                <p className="form-hint">Code expires at: {new Date(verificationContext.expiresAt).toLocaleString()}</p>
              ) : null}
              <div className="verification-form">
                <label>
                  Email verification code
                  <input
                    type="text"
                    inputMode="numeric"
                    autoComplete="one-time-code"
                    placeholder="6-digit code"
                    value={verifyCode}
                    onChange={(event) => setVerifyCode(event.target.value)}
                    onKeyDown={(event) => {
                      if (event.key === "Enter") {
                        event.preventDefault();
                        onVerifyCode();
                      }
                    }}
                  />
                </label>
                <div className="verification-actions">
                  <button
                    type="button"
                    className="btn btn-primary"
                    disabled={verifying || !verifyCode.trim()}
                    onClick={onVerifyCode}
                  >
                    {verifying ? "Verifying..." : "Verify email"}
                  </button>
                  <button
                    type="button"
                    className="btn btn-ghost"
                    onClick={onResendVerification}
                    disabled={resendingVerification || verifying}
                  >
                    {resendingVerification ? "Sending..." : "Resend code"}
                  </button>
                </div>
              </div>
              {verifyStatus.message ? <p className={`form-status ${verifyStatus.type}`}>{verifyStatus.message}</p> : null}
            </div>
          ) : null}
        </form>

        <article className="card">
          <h3>Verification status</h3>
          <p>Track your request with the ID returned after submission.</p>
          <form className="form" onSubmit={onTrackStatus}>
            <label>
              Onboarding request ID
              <input
                name="requestId"
                type="text"
                value={trackId}
                onChange={(event) => setTrackId(event.target.value)}
                placeholder="e.g. 2c8c3d02-..."
              />
            </label>
            <button type="submit" className="btn btn-ghost" disabled={tracking}>
              {tracking ? "Checking..." : "Check status"}
            </button>
          </form>
          {trackError ? <p className="form-status error">{trackError}</p> : null}
          {trackedRequest ? (
            <div className="status-block">
              <p className={`status-badge ${verificationStatus || "pending"}`}>{trackedRequest.verificationStatus}</p>
              <div className="status-list">
                <p><strong>Church:</strong> {trackedRequest.churchName}</p>
                <p><strong>Admin:</strong> {trackedRequest.adminFullName}</p>
                <p>
                  <strong>Selected Growth plan:</strong>{" "}
                  {trackedRequest.subscriptionPlanLabel ||
                    (trackedRequest.subscriptionPlanCode === "GROWTH_ANNUAL" ? "Growth Annual (R4,990/year)" : "Growth Monthly (R499/month)")}
                </p>
                <p><strong>Admin email verified:</strong> {trackedRequest.adminEmailVerified ? "Yes" : "Pending"}</p>
                <p>
                  <strong>PayFast activation:</strong>{" "}
                  {trackedRequest.payfastConnectRequested
                    ? `Requested (${trackedRequest.payfastConnectStatus || "pending"})`
                    : "Not requested"}
                </p>
                {trackedRequest.payfastConnectError ? (
                  <p><strong>PayFast note:</strong> {trackedRequest.payfastConnectError}</p>
                ) : null}
                <p><strong>CIPC document:</strong> {trackedRequest.cipcFilename || "Missing"}</p>
                {trackedRequest.adminEmailVerificationSentAt ? (
                  <p><strong>Verification sent:</strong> {new Date(trackedRequest.adminEmailVerificationSentAt).toLocaleString()}</p>
                ) : null}
                <p><strong>Verified at:</strong> {trackedRequest.verifiedAt ? new Date(trackedRequest.verifiedAt).toLocaleString() : "Pending review"}</p>
                {trackedRequest.verificationNote ? <p><strong>Note:</strong> {trackedRequest.verificationNote}</p> : null}
              </div>
              {verificationStatus === "rejected" && trackedRequest.verificationNote ? (
                <p className="form-status error"><strong>Rejection reason:</strong> {trackedRequest.verificationNote}</p>
              ) : null}
            </div>
          ) : null}
          <p className="form-hint">Need assistance? Use <a href={WHATSAPP_LINK} target="_blank" rel="noreferrer">WhatsApp support ({WHATSAPP_NUMBER_DISPLAY})</a>.</p>
        </article>
      </div>
    </section>
  );
}

function MembersPage() {
  return (
    <section className="section page">
      <h1>For Members</h1>
      <p className="lead">Give in seconds with transparent pricing and secure checkout.</p>
      <div className="grid-2">
        <article className="card">
          <h3>Choose your fund</h3>
          <p>Select the fund your church supports: Tithe, Offering, Building, or campaign-specific giving.</p>
        </article>
        <article className="card">
          <h3>See costs before paying</h3>
          <p>Before checkout, members see Amount, Processing fee, and Total charged.</p>
        </article>
        <article className="card">
          <h3>Secure PayFast checkout</h3>
          <p>Payment is processed via PayFast with callback confirmation and receipt-ready transaction references.</p>
        </article>
        <article className="card notice">
          <h3>Processing fee disclosure</h3>
          <p>
            Processing fee is <strong>R2.50 + 0.75% of amount</strong>.<br />
            Total charged = donation amount + processing fee.
          </p>
        </article>
      </div>
    </section>
  );
}

function JobsPage() {
  const [jobs, setJobs] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [meta, setMeta] = useState({ count: 0, returned: 0 });
  const [searchDraft, setSearchDraft] = useState("");
  const [search, setSearch] = useState("");
  const [employmentType, setEmploymentType] = useState("");

  useEffect(() => {
    let alive = true;
    setLoading(true);
    setError("");

    const params = new URLSearchParams();
    params.set("limit", "30");
    if (search) params.set("search", search);
    if (employmentType) params.set("employmentType", employmentType);

    fetch(`${API_BASE}/api/public/jobs?${params.toString()}`, { cache: "no-store" })
      .then(async (response) => {
        const raw = await response.text();
        const json = parseJsonSafe(raw);
        if (!response.ok) throw new Error(json?.error || `Could not load jobs (HTTP ${response.status})`);
        if (!alive) return;
        setJobs(Array.isArray(json?.jobs) ? json.jobs : []);
        setMeta(json?.meta || { count: 0, returned: 0 });
      })
      .catch((err) => {
        if (!alive) return;
        setJobs([]);
        setMeta({ count: 0, returned: 0 });
        setError(err?.message || "Could not load jobs");
      })
      .finally(() => {
        if (alive) setLoading(false);
      });

    return () => {
      alive = false;
    };
  }, [search, employmentType]);

  function onApplyFilter(event) {
    event.preventDefault();
    setSearch(searchDraft.trim());
  }

  return (
    <section className="section page jobs-page">
      <div className="jobs-page-head">
        <h1>Jobs</h1>
        <p className="lead">Church and platform opportunities across South Africa.</p>
      </div>

      <form className="card jobs-filter-form" onSubmit={onApplyFilter}>
        <label>
          Search
          <input
            type="text"
            value={searchDraft}
            onChange={(event) => setSearchDraft(event.target.value)}
            placeholder="Role, church, location, department"
          />
        </label>
        <label>
          Employment type
          <select value={employmentType} onChange={(event) => setEmploymentType(event.target.value)}>
            <option value="">All types</option>
            <option value="FULL_TIME">Full-time</option>
            <option value="PART_TIME">Part-time</option>
            <option value="CONTRACT">Contract</option>
            <option value="INTERNSHIP">Internship</option>
            <option value="VOLUNTEER">Volunteer</option>
          </select>
        </label>
        <button type="submit" className="btn btn-primary">Apply</button>
      </form>

      <p className="jobs-meta">Showing {meta.returned || jobs.length} of {meta.count || 0}</p>

      {error ? <p className="form-status error">{error}</p> : null}
      {loading ? <p className="form-hint">Loading jobs...</p> : null}

      {!loading && !error && !jobs.length ? (
        <article className="card jobs-empty">
          <h3>No open roles right now</h3>
          <p>Check again later or contact us for partnership opportunities.</p>
        </article>
      ) : null}

      {!loading && !error && jobs.length ? (
        <div className="jobs-grid">
          {jobs.map((job) => (
            <article className="card job-card" key={job.id}>
              <p className="job-chip">{formatEmploymentType(job.employmentType)}</p>
              <h3>{job.title}</h3>
              <p className="job-subtitle">{job.churchName || "Churpay"}{job.location ? ` • ${job.location}` : ""}</p>
              {job.summary ? <p>{job.summary}</p> : null}
              <div className="job-card-meta">
                <span>Closes: {formatJobDate(job.expiresAt)}</span>
                <span>Published: {formatJobDate(job.publishedAt || job.createdAt)}</span>
              </div>
              <div className="job-card-actions">
                <Link to={`/jobs/${encodeURIComponent(job.slug)}`} className="btn btn-primary">View role</Link>
                {job.applicationUrl ? (
                  <a href={job.applicationUrl} className="btn btn-ghost" target="_blank" rel="noreferrer">Apply</a>
                ) : job.applicationEmail ? (
                  <a href={`mailto:${job.applicationEmail}`} className="btn btn-ghost">Apply by email</a>
                ) : null}
              </div>
            </article>
          ))}
        </div>
      ) : null}
    </section>
  );
}

function JobDetailPage() {
  const { slug = "" } = useParams();
  const [job, setJob] = useState(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [applyStatus, setApplyStatus] = useState({ type: "", message: "" });
  const [applying, setApplying] = useState(false);

  useEffect(() => {
    let alive = true;
    setLoading(true);
    setError("");
    setJob(null);
    setApplyStatus({ type: "", message: "" });

    fetch(`${API_BASE}/api/public/jobs/${encodeURIComponent(slug)}`, { cache: "no-store" })
      .then(async (response) => {
        const raw = await response.text();
        const json = parseJsonSafe(raw);
        if (!response.ok) throw new Error(json?.error || `Could not load job (HTTP ${response.status})`);
        if (!alive) return;
        setJob(json?.job || null);
      })
      .catch((err) => {
        if (!alive) return;
        setError(err?.message || "Could not load job details");
      })
      .finally(() => {
        if (alive) setLoading(false);
      });

    return () => {
      alive = false;
    };
  }, [slug]);

  async function onApplyOnline(event) {
    event.preventDefault();
    const formEl = event.currentTarget;
    const form = new FormData(formEl);
    const fullName = String(form.get("fullName") || "").trim();
    const email = String(form.get("email") || "").trim();
    const phone = String(form.get("phone") || "").trim();
    const message = String(form.get("message") || "").trim();
    const cvFile = form.get("cvFile");

    if (!fullName || !email) {
      setApplyStatus({ type: "error", message: "Please provide your full name and email." });
      return;
    }
    if (!(cvFile instanceof File) || !cvFile.size) {
      setApplyStatus({ type: "error", message: "Please attach your CV (PDF or DOCX)." });
      return;
    }

    setApplying(true);
    setApplyStatus({ type: "", message: "" });

    try {
      const cvPayload = await fileToPayload(cvFile, { label: "CV", maxBytes: 8 * 1024 * 1024 });
      const payload = {
        fullName,
        email,
        phone,
        message,
        cvDocument: cvPayload,
      };

      const response = await fetch(`${API_BASE}/api/public/jobs/${encodeURIComponent(slug)}/apply`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      const raw = await response.text();
      const json = parseJsonSafe(raw);
      if (!response.ok) {
        throw new Error(json?.error || `Application failed (HTTP ${response.status})`);
      }

      setApplyStatus({ type: "success", message: "Application submitted. Check your email for confirmation." });
      // Don't access SyntheticEvent fields after awaits; hold DOM element ref.
      if (formEl && typeof formEl.reset === "function") formEl.reset();
    } catch (err) {
      setApplyStatus({ type: "error", message: err?.message || "Could not submit application" });
    } finally {
      setApplying(false);
    }
  }

  if (loading) {
    return (
      <section className="section page">
        <p className="form-hint">Loading job details...</p>
      </section>
    );
  }

  if (error || !job) {
    return (
      <section className="section page">
        <h1>Job not found</h1>
        <p className="lead">{error || "The role may have closed or moved."}</p>
        <Link to="/jobs" className="btn btn-primary">Back to jobs</Link>
      </section>
    );
  }

  return (
    <section className="section page job-detail-page">
      <Link to="/jobs" className="btn btn-ghost">Back to jobs</Link>
      <article className="card job-detail-card">
        <p className="job-chip">{formatEmploymentType(job.employmentType)}</p>
        <h1>{job.title}</h1>
        <p className="lead">{job.churchName || "Churpay"}{job.location ? ` • ${job.location}` : ""}</p>
        <div className="job-card-meta">
          <span>Published: {formatJobDate(job.publishedAt || job.createdAt)}</span>
          <span>Closes: {formatJobDate(job.expiresAt)}</span>
        </div>
        {job.summary ? <p className="job-detail-summary">{job.summary}</p> : null}

        <section className="job-detail-block">
          <h3>Role description</h3>
          <p className="job-pre">{job.description}</p>
        </section>

        {job.requirements ? (
          <section className="job-detail-block">
            <h3>Requirements</h3>
            <p className="job-pre">{job.requirements}</p>
          </section>
        ) : null}

        <div className="job-card-actions">
          {job.applicationUrl ? (
            <a href={job.applicationUrl} className="btn btn-primary" target="_blank" rel="noreferrer">Apply now</a>
          ) : null}
          {job.applicationEmail ? (
            <a href={`mailto:${job.applicationEmail}`} className="btn btn-ghost">Apply by email</a>
          ) : null}
        </div>
      </article>

      <article className="card job-apply-card">
        <h3>Apply online</h3>
        <p className="form-hint">Fill in your details and upload your CV. We will send it to the role owner.</p>
        <form className="form" onSubmit={onApplyOnline}>
          <label>
            Full name
            <input name="fullName" type="text" required />
          </label>
          <label>
            Email
            <input name="email" type="email" required />
          </label>
          <label>
            Phone (optional)
            <input name="phone" type="text" />
          </label>
          <label>
            Message (optional)
            <textarea name="message" rows={4} />
          </label>
          <label>
            CV (PDF or DOCX)
            <input name="cvFile" type="file" accept=".pdf,.doc,.docx,application/pdf,application/msword,application/vnd.openxmlformats-officedocument.wordprocessingml.document" required />
          </label>
          <button type="submit" className="btn btn-primary" disabled={applying}>
            {applying ? "Submitting..." : "Submit application"}
          </button>
          {applyStatus.message ? <p className={`form-status ${applyStatus.type}`}>{applyStatus.message}</p> : null}
        </form>
      </article>
    </section>
  );
}

function PricingPage() {
  const examples = [50, 100, 500, 1000].map((amount) => {
    const fee = +(2.5 + amount * 0.0075).toFixed(2);
    const total = +(amount + fee).toFixed(2);
    return { amount, fee, total };
  });

  return (
    <section className="section page">
      <h1>Pricing</h1>
      <p className="lead">Churpay uses a transparent processing fee model. No subscription framing on this page.</p>
      <article className="card pricing-formula">
        <h3>Processing fee formula</h3>
        <p><strong>fee = R2.50 + (amount × 0.75%)</strong></p>
        <p><strong>total charged = amount + fee</strong></p>
      </article>
      <article className="card">
        <h3>Worked examples (ZAR)</h3>
        <div className="table-wrap">
          <table className="table">
            <thead>
              <tr>
                <th>Amount</th>
                <th>Processing fee</th>
                <th>Total charged</th>
              </tr>
            </thead>
            <tbody>
              {examples.map((row) => (
                <tr key={row.amount}>
                  <td>R {row.amount.toFixed(2)}</td>
                  <td>R {row.fee.toFixed(2)}</td>
                  <td>R {row.total.toFixed(2)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </article>
    </section>
  );
}

function SecurityPage() {
  return (
    <section className="section page">
      <h1>Security & Trust</h1>
      <p className="lead">Built with practical controls required for payment operations.</p>
      <div className="grid-2">
        <article className="card">
          <h3>Payment processing</h3>
          <p>PayFast live mode with signature-validated callback flow and intent-to-transaction reconciliation.</p>
        </article>
        <article className="card">
          <h3>Transport security</h3>
          <p>TLS/HTTPS via Let’s Encrypt certificates and Nginx reverse proxy hardening.</p>
        </article>
        <article className="card">
          <h3>Access control</h3>
          <p>JWT-based authentication with role gates for member, admin, and super admin operations.</p>
        </article>
        <article className="card">
          <h3>Operational safety</h3>
          <p>Rate limiting, CORS allowlist, structured logs, and production runbook incident playbooks.</p>
        </article>
      </div>
    </section>
  );
}

function AboutPage() {
  return (
    <section className="section page">
      <h1>About Churpay</h1>
      <p className="lead">Our mission is to make church giving simple, transparent, and accountable.</p>
      <div className="grid-2">
        <article className="card">
          <p>
            Churpay is purpose-built for churches in South Africa. We focus on practical tools that help ministry teams run
            reliable giving operations while keeping member experience clear and fast.
          </p>
        </article>

        <article className="card app-download-card">
          <h3>Get the Churpay app</h3>
          <p>Available for iPhone and Android. Download and start giving in minutes.</p>
          <div className="store-buttons">
            <ExternalCta href={IOS_APP_LINK} className="store-btn">
              <span className="store-icon" aria-hidden="true">iOS</span>
              <span>
                <strong>Download on the</strong>
                <small>App Store</small>
              </span>
            </ExternalCta>
            <ExternalCta href={ANDROID_APP_LINK} className="store-btn">
              <span className="store-icon" aria-hidden="true">▶</span>
              <span>
                <strong>Get it on</strong>
                <small>Google Play</small>
              </span>
            </ExternalCta>
          </div>
        </article>
      </div>
    </section>
  );
}

function BookDemoPage() {
  const [status, setStatus] = useState({ type: "", message: "" });
  const [submitting, setSubmitting] = useState(false);
  const [availabilityLoading, setAvailabilityLoading] = useState(true);
  const [availabilityError, setAvailabilityError] = useState("");
  const [supportedTimeSlots, setSupportedTimeSlots] = useState(() => [...DEFAULT_BOOK_DEMO_TIME_SLOTS]);
  const [unavailableSlots, setUnavailableSlots] = useState([]);
  const [unavailableDates, setUnavailableDates] = useState([]);
  const [fullyUnavailableDates, setFullyUnavailableDates] = useState([]);
  const [selectedDate, setSelectedDate] = useState("");
  const [selectedTime, setSelectedTime] = useState("");
  const minDate = useMemo(() => todayIsoDate(), []);
  const timezone = useMemo(() => {
    try {
      return Intl.DateTimeFormat().resolvedOptions().timeZone || "";
    } catch (_err) {
      return "";
    }
  }, []);
  const fullyUnavailableDateSet = useMemo(() => new Set(fullyUnavailableDates), [fullyUnavailableDates]);
  const selectedDateUnavailableTimes = useMemo(() => {
    if (!selectedDate) return [];
    const set = new Set();
    for (const slot of unavailableSlots) {
      if (String(slot?.date || "") !== selectedDate) continue;
      const time = String(slot?.time || "").slice(0, 5);
      if (/^\d{2}:\d{2}$/.test(time)) set.add(time);
    }
    return [...set].sort();
  }, [selectedDate, unavailableSlots]);
  const selectedDateUnavailableTimeSet = useMemo(
    () => new Set(selectedDateUnavailableTimes),
    [selectedDateUnavailableTimes]
  );
  const isSelectedDateFullyUnavailable = !!selectedDate && fullyUnavailableDateSet.has(selectedDate);
  const unavailableDatePreview = useMemo(() => {
    if (!unavailableDates.length) return "";
    const sample = unavailableDates.slice(0, 6).join(", ");
    const remaining = unavailableDates.length - 6;
    return remaining > 0 ? `${sample} +${remaining} more` : sample;
  }, [unavailableDates]);

  async function refreshAvailability(isAlive = () => true) {
    if (!isAlive()) return;
    setAvailabilityLoading(true);
    setAvailabilityError("");
    try {
      const response = await fetch(`${API_BASE}/api/public/book-demo/availability?days=60`, { cache: "no-store" });
      const raw = await response.text();
      const json = parseJsonSafe(raw);
      if (!response.ok) throw new Error(json?.error || `Could not load booking availability (HTTP ${response.status})`);

      const slots = Array.isArray(json?.unavailableSlots)
        ? json.unavailableSlots
            .map((slot) => ({
              date: String(slot?.date || ""),
              time: String(slot?.time || "").slice(0, 5),
              status: String(slot?.status || "").toUpperCase(),
            }))
            .filter((slot) => /^\d{4}-\d{2}-\d{2}$/.test(slot.date) && /^\d{2}:\d{2}$/.test(slot.time))
        : [];
      const dates = Array.isArray(json?.unavailableDates)
        ? [...new Set(json.unavailableDates.map((date) => String(date || "")).filter((date) => /^\d{4}-\d{2}-\d{2}$/.test(date)))].sort()
        : [...new Set(slots.map((slot) => slot.date))].sort();
      const fullDates = Array.isArray(json?.fullyUnavailableDates)
        ? [...new Set(json.fullyUnavailableDates.map((date) => String(date || "")).filter((date) => /^\d{4}-\d{2}-\d{2}$/.test(date)))].sort()
        : [];
      const slotOptions = Array.isArray(json?.supportedTimeSlots)
        ? json.supportedTimeSlots
            .map((time) => String(time || "").slice(0, 5))
            .filter((time) => /^\d{2}:\d{2}$/.test(time))
        : [];

      if (!isAlive()) return;
      setUnavailableSlots(slots);
      setUnavailableDates(dates);
      setFullyUnavailableDates(fullDates);
      setSupportedTimeSlots(slotOptions.length ? [...new Set(slotOptions)] : [...DEFAULT_BOOK_DEMO_TIME_SLOTS]);
    } catch (err) {
      if (!isAlive()) return;
      setAvailabilityError(err?.message || "Could not load booking availability");
    } finally {
      if (!isAlive()) return;
      setAvailabilityLoading(false);
    }
  }

  useEffect(() => {
    let alive = true;
    refreshAvailability(() => alive);
    return () => {
      alive = false;
    };
  }, []);

  async function onSubmit(event) {
    event.preventDefault();
    const formEl = event.currentTarget;
    const form = new FormData(formEl);
    const payload = {
      fullName: String(form.get("fullName") || "").trim(),
      churchName: String(form.get("churchName") || "").trim(),
      email: String(form.get("email") || "").trim(),
      phone: String(form.get("phone") || "").trim(),
      preferredDate: String(selectedDate || "").trim(),
      preferredTime: String(selectedTime || "").trim(),
      meetingType: String(form.get("meetingType") || "").trim(),
      notes: String(form.get("notes") || "").trim(),
      timezone,
    };

    if (!payload.fullName || !payload.churchName || !payload.email || !payload.preferredDate || !payload.preferredTime) {
      setStatus({ type: "error", message: "Please complete name, church, email, and your preferred date/time." });
      return;
    }
    if (isSelectedDateFullyUnavailable || selectedDateUnavailableTimeSet.has(payload.preferredTime)) {
      setStatus({ type: "error", message: "Selected slot is unavailable. Please choose another date or time." });
      await refreshAvailability();
      return;
    }

    setSubmitting(true);
    setStatus({ type: "", message: "" });

    try {
      const response = await fetch(`${API_BASE}/api/public/book-demo`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      const raw = await response.text();
      const json = parseJsonSafe(raw);
      if (!response.ok) {
        if (json?.code === "DEMO_SLOT_UNAVAILABLE") {
          setStatus({ type: "error", message: "That slot was just booked. Please choose another date or time." });
          await refreshAvailability();
          return;
        }
        throw new Error(json?.error || `Could not submit booking (HTTP ${response.status})`);
      }

      setStatus({ type: "success", message: "Booking request received. We will contact you to confirm the meeting." });
      // Don't access SyntheticEvent fields after awaits; hold DOM element ref.
      if (formEl && typeof formEl.reset === "function") formEl.reset();
      setSelectedDate("");
      setSelectedTime("");
      await refreshAvailability();
    } catch (err) {
      setStatus({ type: "error", message: err.message || "Booking request failed. Use WhatsApp below." });
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <section className="section page">
      <h1>Book a demo</h1>
      <p className="lead">Choose a time and we will confirm the meeting with your church team.</p>
      <div className="grid-2">
        <form className="card form" onSubmit={onSubmit}>
          <label>
            Full name
            <input name="fullName" type="text" required />
          </label>
          <label>
            Church name
            <input name="churchName" type="text" required />
          </label>
          <label>
            Email
            <input name="email" type="email" required />
          </label>
          <label>
            Phone
            <input name="phone" type="text" />
          </label>
          <label>
            Preferred date
            <input
              name="preferredDate"
              type="date"
              required
              min={minDate}
              value={selectedDate}
              onChange={(event) => {
                const nextDate = String(event.target.value || "");
                setSelectedDate(nextDate);
                if (!nextDate) {
                  setSelectedTime("");
                  return;
                }
                if (fullyUnavailableDateSet.has(nextDate)) {
                  setSelectedTime("");
                  return;
                }
                const nextDateUnavailableTimes = new Set(
                  unavailableSlots
                    .filter((slot) => String(slot?.date || "") === nextDate)
                    .map((slot) => String(slot?.time || "").slice(0, 5))
                );
                if (nextDateUnavailableTimes.has(selectedTime)) {
                  setSelectedTime("");
                }
              }}
            />
          </label>
          <label>
            Preferred time
            <select
              name="preferredTime"
              required
              value={selectedTime}
              disabled={!selectedDate || isSelectedDateFullyUnavailable || availabilityLoading}
              onChange={(event) => setSelectedTime(String(event.target.value || ""))}
            >
              <option value="">
                {!selectedDate
                  ? "Select date first"
                  : isSelectedDateFullyUnavailable
                    ? "Selected date unavailable"
                    : "Select available time"}
              </option>
              {supportedTimeSlots.map((time) => {
                const unavailable = !!selectedDate && selectedDateUnavailableTimeSet.has(time);
                return (
                  <option key={time} value={time} disabled={unavailable}>
                    {unavailable ? `${time} (Unavailable)` : time}
                  </option>
                );
              })}
            </select>
          </label>
          <label>
            Meeting type
            <select name="meetingType" defaultValue="Google Meet">
              <option value="Google Meet">Google Meet</option>
              <option value="Phone call">Phone call</option>
              <option value="WhatsApp call">WhatsApp call</option>
            </select>
          </label>
          <label>
            Notes (optional)
            <textarea name="notes" rows={4} />
          </label>
          <button type="submit" className="btn btn-primary" disabled={submitting}>
            {submitting ? "Submitting..." : "Request booking"}
          </button>
          {status.message ? <p className={`form-status ${status.type}`}>{status.message}</p> : null}
          {availabilityLoading ? <p className="form-hint">Checking unavailable demo slots...</p> : null}
          {availabilityError ? <p className="form-hint">{availabilityError}</p> : null}
          {unavailableDatePreview ? (
            <p className="form-hint">Unavailable days (booked or confirmed): {unavailableDatePreview}</p>
          ) : null}
          {selectedDate ? (
            <p className="form-hint">
              Unavailable times for {selectedDate}: {selectedDateUnavailableTimes.length ? selectedDateUnavailableTimes.join(", ") : "none"}
            </p>
          ) : null}
          {timezone ? <p className="form-hint">Your timezone: {timezone}</p> : null}
        </form>

        <article className="card notice">
          <h3>Prefer WhatsApp?</h3>
          <p>
            You can also message us directly on WhatsApp and we will schedule the demo with you.
          </p>
          <p>
            <a className="btn btn-ghost" href={WHATSAPP_LINK} target="_blank" rel="noreferrer">WhatsApp support</a>
          </p>
        </article>
      </div>
    </section>
  );
}

function ContactPage() {
  const [status, setStatus] = useState({ type: "", message: "" });
  const [submitting, setSubmitting] = useState(false);

  async function onSubmit(event) {
    event.preventDefault();
    const formEl = event.currentTarget;
    const form = new FormData(formEl);
    const payload = {
      fullName: String(form.get("fullName") || "").trim(),
      churchName: String(form.get("churchName") || "").trim(),
      email: String(form.get("email") || "").trim(),
      phone: String(form.get("phone") || "").trim(),
      message: String(form.get("message") || "").trim(),
    };

    if (!payload.fullName || !payload.email || !payload.message) {
      setStatus({ type: "error", message: "Please complete full name, email, and message." });
      return;
    }

    setSubmitting(true);
    setStatus({ type: "", message: "" });

    try {
      const response = await fetch(`${API_BASE}/api/public/contact`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      const json = await response.json().catch(() => null);
      if (!response.ok) throw new Error(json?.error || "Could not send message");

      setStatus({ type: "success", message: "Thanks. We received your message and will contact you shortly." });
      // Don't access SyntheticEvent fields after awaits; hold DOM element ref.
      if (formEl && typeof formEl.reset === "function") formEl.reset();
    } catch (err) {
      setStatus({ type: "error", message: err.message || "Submission failed. Use WhatsApp below." });
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <section className="section page">
      <h1>Contact</h1>
      <p className="lead">Book onboarding, ask product questions, or request support.</p>
      <div className="grid-2">
        <form className="card form" onSubmit={onSubmit}>
          <label>
            Full name
            <input name="fullName" type="text" required />
          </label>
          <label>
            Church name
            <input name="churchName" type="text" />
          </label>
          <label>
            Email
            <input name="email" type="email" required />
          </label>
          <label>
            Phone
            <input name="phone" type="text" />
          </label>
          <label>
            Message
            <textarea name="message" rows={4} required />
          </label>
          <button type="submit" className="btn btn-primary" disabled={submitting}>
            {submitting ? "Sending..." : "Send message"}
          </button>
          {status.message ? <p className={`form-status ${status.type}`}>{status.message}</p> : null}
        </form>
        <article className="card">
          <h3>Direct channels</h3>
          <p>Email: <a href="mailto:support@churpay.com">support@churpay.com</a></p>
          <p>WhatsApp: <a href={WHATSAPP_LINK} target="_blank" rel="noreferrer">{WHATSAPP_NUMBER_DISPLAY}</a></p>
          <p>Admin portal: <a href="https://api.churpay.com/admin/">api.churpay.com/admin</a></p>
          <p>Super portal: <a href="https://api.churpay.com/super/">api.churpay.com/super</a></p>
        </article>
      </div>
    </section>
  );
}

function LegalPage({ title, children }) {
  return (
    <section className="section page">
      <h1>{title}</h1>
      <article className="card legal-copy">{children}</article>
    </section>
  );
}

function DeleteAccountPage() {
  return (
    <LegalPage title="Churpay Account Deletion Request">
      <p>
        Users may request deletion of their Churpay account and associated personal data by emailing:
      </p>
      <p>
        <a href="mailto:support@churpay.co.za">support@churpay.co.za</a>
      </p>
      <p>Include:</p>
      <ul>
        <li>Full name</li>
        <li>Registered email address</li>
        <li>Phone number (if applicable)</li>
      </ul>
      <p>What will be deleted:</p>
      <ul>
        <li>Profile information</li>
        <li>Login credentials</li>
        <li>Donation history visibility</li>
        <li>Linked devices</li>
      </ul>
      <p>What may be retained:</p>
      <ul>
        <li>
          Transaction records required for financial compliance and auditing purposes (retained according to
          South African financial regulations)
        </li>
      </ul>
      <p>Deletion requests are processed within 7-14 business days.</p>
    </LegalPage>
  );
}

function LegalDocumentPage({ docKey, fallbackTitle, fallbackBody }) {
  const [loading, setLoading] = useState(true);
  const [doc, setDoc] = useState(null);
  const [error, setError] = useState("");

  useEffect(() => {
    let alive = true;
    setLoading(true);
    setError("");
    setDoc(null);

    fetchLegalDocument(docKey)
      .then((data) => {
        if (!alive) return;
        setDoc(data || null);
      })
      .catch((err) => {
        if (!alive) return;
        setError(err?.message || "Could not load document");
        setDoc(null);
      })
      .finally(() => {
        if (alive) setLoading(false);
      });

    return () => {
      alive = false;
    };
  }, [docKey]);

  return (
    <LegalPage title={doc?.title || fallbackTitle}>
      {loading ? <p className="form-hint">Loading…</p> : null}
      {!loading && doc?.body ? renderPlainTextBody(doc.body) : null}
      {!loading && !doc?.body ? fallbackBody : null}
      {!loading && error && !doc?.body ? <p className="form-hint">{error}</p> : null}
    </LegalPage>
  );
}

function StatusPage() {
  const [loading, setLoading] = useState(true);
  const [result, setResult] = useState({ ok: false, statusCode: 0, checkedAt: "" });

  useEffect(() => {
    let alive = true;
    async function check() {
      try {
        const res = await fetch(`${API_BASE}/health`, { cache: "no-store" });
        const json = await res.json().catch(() => null);
        if (!alive) return;
        setResult({
          ok: !!json?.ok,
          statusCode: res.status,
          checkedAt: new Date().toISOString(),
        });
      } catch (_err) {
        if (!alive) return;
        setResult({ ok: false, statusCode: 0, checkedAt: new Date().toISOString() });
      } finally {
        if (alive) setLoading(false);
      }
    }
    check();
    return () => {
      alive = false;
    };
  }, []);

  const humanTime = useMemo(() => {
    if (!result.checkedAt) return "-";
    const d = new Date(result.checkedAt);
    return Number.isNaN(d.getTime()) ? result.checkedAt : d.toLocaleString();
  }, [result.checkedAt]);

  return (
    <section className="section page">
      <h1>Status</h1>
      <article className="card">
        <p><strong>API endpoint:</strong> {API_BASE}/health</p>
        {loading ? <p>Checking API health...</p> : null}
        {!loading ? (
          <>
            <p><strong>Healthy:</strong> {result.ok ? "Yes" : "No"}</p>
            <p><strong>HTTP status:</strong> {result.statusCode || "N/A"}</p>
            <p><strong>Checked at:</strong> {humanTime}</p>
          </>
        ) : null}
      </article>
    </section>
  );
}

function LegacyApiRedirectPage() {
  const location = useLocation();

  useEffect(() => {
    const target = new URL(`${location.pathname}${location.search}${location.hash}`, API_BASE).toString();
    window.location.replace(target);
  }, [location.hash, location.pathname, location.search]);

  return (
    <section className="section page">
      <h1>Opening secure page...</h1>
      <p className="lead">Redirecting to the secure Churpay flow.</p>
    </section>
  );
}

function NotFoundPage() {
  return (
    <section className="section page">
      <h1>Page not found</h1>
      <p className="lead">The page you requested does not exist.</p>
      <Link to="/" className="btn btn-primary">Go home</Link>
    </section>
  );
}

export default function App() {
  useAnalyticsIntegrations();

  return (
    <Layout>
      <Routes>
        <Route path="/" element={<HomePage />} />
        <Route path="/growth" element={<GrowthLandingPage />} />
        <Route path="/g/:joinCode" element={<LegacyApiRedirectPage />} />
        <Route path="/l/:token" element={<LegacyApiRedirectPage />} />
        <Route path="/app" element={<AppHubPage />} />
        <Route path="/app/member" element={<MemberPortalPage apiBase={API_BASE} />} />
        <Route path="/churches" element={<ChurchesPage />} />
        <Route path="/members" element={<MembersPage />} />
        <Route path="/jobs" element={<JobsPage />} />
        <Route path="/jobs/:slug" element={<JobDetailPage />} />
        <Route path="/book-demo" element={<BookDemoPage />} />
        <Route path="/onboarding" element={<ChurchOnboardingPage />} />
        <Route path="/pricing" element={<PricingPage />} />
        <Route path="/security" element={<SecurityPage />} />
        <Route path="/about" element={<AboutPage />} />
        <Route path="/contact" element={<ContactPage />} />
        <Route
          path="/legal/terms"
          element={(
            <LegalDocumentPage
              docKey="terms"
              fallbackTitle="Terms and Conditions"
              fallbackBody={(
                <>
                  <p>Churpay provides payment facilitation and giving operations tooling for churches.</p>
                  <p>By using this service, users agree to lawful use, accurate account information, and payment provider terms.</p>
                  <p>Platform terms may be updated as product, legal, or regulatory requirements change.</p>
                </>
              )}
            />
          )}
        />
        <Route
          path="/legal/privacy"
          element={(
            <LegalDocumentPage
              docKey="privacy"
              fallbackTitle="Privacy Policy"
              fallbackBody={(
                <>
                  <p>Churpay processes personal and transaction data only for giving operations, reconciliation, support, and compliance.</p>
                  <p>Data is protected using role-based access, encrypted transport, and operational controls.</p>
                  <p>Website cookie preferences can be managed from the cookie consent banner.</p>
                  <p>For privacy requests, contact support@churpay.com.</p>
                </>
              )}
            />
          )}
        />
        <Route path="/delete-account" element={<DeleteAccountPage />} />
        <Route path="/status" element={<StatusPage />} />
        <Route path="*" element={<NotFoundPage />} />
      </Routes>
    </Layout>
  );
}
