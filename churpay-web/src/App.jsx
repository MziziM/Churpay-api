import React, { useEffect, useMemo, useRef, useState } from "react";
import { Link, Route, Routes, useLocation, useParams } from "react-router-dom";
import { normalizePlatformStats } from "./platformStats.js";

const API_BASE = import.meta.env.VITE_API_BASE_URL || "https://api.churpay.com";
const ADMIN_PORTAL_URL = "https://api.churpay.com/admin/";
const APP_LINK = (import.meta.env.VITE_APP_LINK || "").trim();
const APP_STORE_APP_LINK = "https://apps.apple.com/app/id6759453825";
const GOOGLE_PLAY_APP_LINK = "https://play.google.com/store/apps/details?id=com.churgroup.churpaydemo&pcampaignid=web_share";
const RAW_IOS_APP_LINK = (import.meta.env.VITE_IOS_APP_LINK || "").trim();
const IOS_APP_LINK = RAW_IOS_APP_LINK && !RAW_IOS_APP_LINK.includes("idYOUR_APP_ID") ? RAW_IOS_APP_LINK : APP_STORE_APP_LINK;
const ANDROID_APP_LINK = (import.meta.env.VITE_ANDROID_APP_LINK || "").trim() || APP_LINK || GOOGLE_PLAY_APP_LINK;
const WHATSAPP_NUMBER_DISPLAY = "+27 60 870 6840";
const WHATSAPP_LINK = "https://wa.me/27608706840?text=Hi%20Churpay%2C%20I%20want%20to%20onboard%20my%20church";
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
const PLATFORM_FEE_TIERS = Object.freeze([
  {
    plan: "Starter",
    price: "Free",
    annual: "Free",
    bestFor: "Get started with giving",
    fixed: 2.5,
    pct: 0.015,
    fee: "R2.50 + 1.5%",
    example: "R4.00 on R100",
    features: "For churches with 0-99 members: basic giving records, QR links, receipts, member directory, simple finance overview, basic statements, projects, and church jobs.",
    featureList: ["0-99 members", "Basic giving records", "QR links", "Receipts", "Member directory", "Simple finance overview", "Projects", "Church jobs"],
  },
  {
    plan: "Growth",
    price: "R499/mo",
    annual: "R4,999/yr",
    bestFor: "Growing churches",
    fixed: 2.5,
    pct: 0.0125,
    fee: "R2.50 + 1.25%",
    example: "R3.75 on R100",
    features: "For churches with 100-499 members: everything in Starter, plus Church Life, communications, payroll, church-recorded cash verification, expenses, recurring giving, statement import, budgets, care, attendance, and broadcasts.",
    featureList: ["100-499 members", "Everything in Starter", "Church Life", "Comms", "Payroll", "Church cash ledger", "Recurring giving", "Statements and budgets"],
  },
  {
    plan: "Church+",
    price: "R1,499/mo",
    annual: "R14,999/yr",
    bestFor: "500+ member churches",
    fixed: 2.5,
    pct: 0.01,
    fee: "R2.50 + 1%",
    example: "R3.50 on R100",
    features: "For churches with 500+ members: everything in Growth, plus governance and compliance controls with pledges, 18A receipt files in the PBO’s name (SARS-approved Part II donations only — not ordinary tithes), audit history, advanced exports, higher messaging allowance, priority onboarding, and priority support.",
    featureList: ["500+ members", "Everything in Growth", "Pledge tracking", "18A receipts in the church’s name (Part II only)", "Audit history", "Advanced exports", "Higher messaging", "Priority support"],
  },
]);
const CHURCH_SIZE_CATEGORY_OPTIONS = Object.freeze([
  {
    code: "0_99",
    label: "0-99 people",
    detail: "Includes children, youth, and regular attendees.",
    plan: "Starter",
    price: "Free",
    fee: "R2.50 + 1.5%",
  },
  {
    code: "100_499",
    label: "100-499 people",
    detail: "For growing churches with more teams and admin needs.",
    plan: "Growth",
    price: "R499/mo or R4,999/yr",
    fee: "R2.50 + 1.25%",
  },
  {
    code: "500_PLUS",
    label: "500+ people",
    detail: "For large churches that need higher capacity and governance.",
    plan: "Church+",
    price: "R1,499/mo or R14,999/yr",
    fee: "R2.50 + 1%",
  },
]);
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
    code: "STARTER_FREE",
    sizeCategory: "0_99",
    title: "Starter Free",
    price: "Free",
    note: "No trial needed. Keep Starter free for churches with 0-99 people.",
  },
  {
    code: "GROWTH_MONTHLY",
    sizeCategory: "100_499",
    title: "Growth Monthly",
    price: "30-day Growth trial, then R499 / month",
    note: "Flexible monthly billing after the trial.",
  },
  {
    code: "GROWTH_ANNUAL",
    sizeCategory: "100_499",
    title: "Growth Annual",
    price: "30-day Growth trial, then R4,999 / year",
    note: "Save R989 compared to monthly billing.",
  },
  {
    code: "CHURCH_PLUS_MONTHLY",
    sizeCategory: "500_PLUS",
    title: "Church+ Monthly",
    price: "30-day Church+ trial, then R1,499 / month",
    note: "For 500+ member churches that need higher capacity and governance.",
  },
  {
    code: "CHURCH_PLUS_ANNUAL",
    sizeCategory: "500_PLUS",
    title: "Church+ Annual",
    price: "30-day Church+ trial, then R14,999 / year",
    note: "Save R2,989 compared to monthly billing.",
  },
]);
const ONBOARDING_LAUNCH_FUNDS = Object.freeze([
  { code: "general", label: "General Offering", required: true },
  { code: "tithe", label: "Tithe", required: true },
  { code: "building", label: "Building fund" },
  { code: "missions", label: "Missions" },
  { code: "welfare", label: "Welfare" },
]);
const CHURCH_SERVICE_DAYS = Object.freeze([
  "Sunday",
  "Monday",
  "Tuesday",
  "Wednesday",
  "Thursday",
  "Friday",
  "Saturday",
]);
const DEFAULT_CHURCH_SERVICE_SCHEDULE = Object.freeze([
  {
    serviceName: "Sunday Main Service",
    dayOfWeek: 0,
    startTime: "09:00",
    durationMinutes: 120,
    timezone: "Africa/Johannesburg",
    active: true,
    autoCreate: true,
  },
]);
function normalizeOnboardingPlanCode(value) {
  return ONBOARDING_GROWTH_PLAN_OPTIONS.some((plan) => plan.code === value) ? value : "GROWTH_MONTHLY";
}

function planCodeForChurchSizeCategory(category) {
  if (category === "0_99") return "STARTER_FREE";
  if (category === "500_PLUS") return "CHURCH_PLUS_MONTHLY";
  return "GROWTH_MONTHLY";
}
const LANDING_NAV_SECTIONS = {
  giving: [
    { id: "products", label: "Products" },
    { to: "/projects", page: "projects", label: "Projects" },
    { to: "/shop", page: "shop", label: "Fundraising shop" },
    { to: "/events", page: "events", label: "Events" },
    { id: "pricing", label: "Pricing" },
    { id: "security", label: "Security" },
  ],
  growth: [
    { id: "products", label: "Products" },
    { to: "/projects", page: "projects", label: "Projects" },
    { to: "/shop", page: "shop", label: "Fundraising shop" },
    { to: "/events", page: "events", label: "Events" },
    { id: "pricing", label: "Pricing" },
    { id: "security", label: "Security" },
  ],
};
const HEADER_SCROLL_OFFSET = 84;

function isLandingRoutePath(pathname) {
  const path = String(pathname || "").trim();
  return path === "/" || path === "/growth" || path === "/pricing" || path === "/security" || path === "/projects" || path === "/shop" || path === "/events";
}

function getShellProductForPath(pathname) {
  const path = String(pathname || "").trim();
  if (
    path === "/" ||
    path === "/app" ||
    path.startsWith("/app/") ||
    path === "/members" ||
    path === "/projects" ||
    path === "/shop" ||
    path === "/events" ||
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

function getLandingNavTarget(section, pageBasePath = "/") {
  if (section?.to) return section.to;
  return `${pageBasePath}#${section.id}`;
}

function isLandingNavActive(section, activeSection, pathname) {
  if (section?.page) return activeSection === section.page || pathname === section.to;
  return activeSection === section.id;
}

function getPageTitleForPath(pathname) {
  const path = String(pathname || "").trim();
  if (path === "/") return "Churpay | Giving App & Church Operating System";
  if (path === "/app" || path.startsWith("/app/")) return "Churpay | Giving App";
  if (path === "/growth" || path === "/pricing" || path === "/security") return "Churpay | Church Operating System";
  if (path === "/projects") return "Churpay | Projects";
  if (path === "/shop") return "Churpay | Fundraising shop";
  if (path === "/events") return "Churpay | Events";
  if (path === "/about") return "Churpay | About";
  if (path === "/contact") return "Churpay | Contact";
  if (path === "/book-demo") return "Churpay | Book a Demo";
  if (path === "/jobs" || path.startsWith("/jobs/")) return "Churpay | Church Jobs";
  if (path === "/careers") return "Churpay | Careers";
  if (path === "/status") return "Churpay | Status";
  if (path === "/delete-account") return "Churpay | Delete Account";
  if (path === "/paystack-review") return "Churpay | Paystack Review";
  if (path === "/legal/privacy") return "Churpay | Privacy Policy";
  if (path === "/legal/terms") return "Churpay | Terms of Service";
  if (path === "/legal/acceptable-use") return "Churpay | Acceptable Use";
  if (path.startsWith("/legal/")) return "Churpay | Legal";
  if (path === "/onboarding") return "Churpay | Church Onboarding";
  return "Churpay";
}

function getMarketingHeaderTitle(pathname) {
  const path = String(pathname || "").trim();
  if (path === "/projects") return "Projects";
  if (path === "/shop") return "Fundraising shop";
  if (path === "/events") return "Events";
  if (path === "/book-demo") return "Book a demo";
  if (path === "/jobs" || path.startsWith("/jobs/")) return "Church Jobs";
  if (path === "/careers") return "ChurPay Jobs";
  if (path === "/about") return "About";
  if (path === "/contact") return "Contact";
  if (path === "/legal/privacy") return "Privacy Policy";
  if (path === "/legal/terms") return "Terms of Service";
  if (path === "/legal/acceptable-use") return "Acceptable Use";
  if (path === "/paystack-review") return "Payment Review";
  if (path === "/delete-account") return "Account Deletion";
  if (path === "/status") return "Status";
  return "";
}

function getPageDescriptionForPath(pathname) {
  const path = String(pathname || "").trim();
  if (path === "/paystack-review") {
    return "Churpay payment-provider review packet covering SaaS product, pricing, KYC checks, Paystack payment flow, disputes, and acceptable use.";
  }
  if (path === "/onboarding") {
    return "Onboard your church to Churpay with church details, admin email verification, bank proof review, launch funds, and Growth plan selection.";
  }
  if (path === "/pricing") return "Churpay pricing for church giving and Growth operations, including monthly and annual plan options.";
  if (path === "/") return "ChurPay for giving. ChurPay Growth for church operations, finance, people, attendance, volunteers, events, and reporting.";
  if (path === "/security") return "Churpay security, access control, payment review, and operational safeguards for churches.";
  if (path === "/projects") return "Browse approved Churpay Projects and support verified church projects with your details or anonymously.";
  if (path === "/shop") return "Shop products sold by verified Churpay churches and help fund their approved projects.";
  if (path === "/events") return "Browse upcoming church events, view posters, and register or buy tickets securely through Churpay.";
  if (path === "/jobs" || path.startsWith("/jobs/")) return "Browse church jobs posted by verified churches using Churpay.";
  if (path === "/careers") return "Explore open roles at Churpay.";
  if (path === "/book-demo") return "Book a Churpay demo for your church team.";
  if (path === "/contact") return "Contact Churpay for onboarding, product questions, or support.";
  if (path === "/about") return "Learn about Churpay and the church operations platform built for South African churches.";
  if (path === "/legal/acceptable-use") return "Churpay acceptable use policy for lawful church giving, events, operations, and payment activity.";
  if (path === "/legal/privacy") return "Churpay privacy policy for personal, church, transaction, and operational data.";
  if (path === "/legal/terms") return "Churpay terms and conditions for churches, members, administrators, and platform users.";
  return "ChurPay for giving. ChurPay Growth for church operations, finance, people, attendance, volunteers, events, and reporting.";
}

function setMetaContent(selector, value) {
  if (typeof document === "undefined") return;
  const node = document.querySelector(selector);
  if (node) node.setAttribute("content", value);
}

function WhatsAppFloatingButton({ liftForConsent = false, consentOffset = 0 }) {
  const { pathname } = useLocation();
  const topic = pathname.includes("onboarding") ? "church onboarding" : pathname.includes("project") ? "a church project" : pathname.includes("shop") ? "a fundraising order" : pathname.includes("member") || pathname.includes("give") || pathname.includes("app") ? "member access or giving" : "Churpay";
  const supportHref = `https://wa.me/27608706840?text=${encodeURIComponent(`Hi Churpay, I need help with ${topic}.`)}`;
  const offsetStyle = liftForConsent && consentOffset > 0
    ? { "--whatsapp-consent-offset": `${consentOffset}px` }
    : undefined;

  return (
    <a
      className={`whatsapp-float${liftForConsent ? " is-consent-visible" : ""}`}
      href={supportHref}
      target="_blank"
      rel="noreferrer"
      aria-label="Chat to Churpay on WhatsApp"
      style={offsetStyle}
    >
      <svg viewBox="0 0 32 32" aria-hidden="true" focusable="false">
        <path d="M16.04 3.2c-7.05 0-12.78 5.66-12.78 12.62 0 2.22.59 4.39 1.71 6.29L3.2 28.8l6.89-1.79a12.91 12.91 0 0 0 5.95 1.46c7.05 0 12.78-5.66 12.78-12.62S23.09 3.2 16.04 3.2Zm0 23.12c-1.91 0-3.78-.51-5.41-1.48l-.39-.23-4.09 1.06 1.09-3.9-.26-.4a10.25 10.25 0 0 1-1.57-5.55c0-5.77 4.73-10.47 10.54-10.47s10.54 4.7 10.54 10.47-4.73 10.5-10.54 10.5Zm5.78-7.85c-.32-.16-1.88-.92-2.17-1.02-.29-.11-.5-.16-.71.16-.21.31-.81 1.02-.99 1.23-.18.21-.37.24-.69.08-.32-.16-1.34-.49-2.55-1.56-.94-.83-1.58-1.86-1.77-2.17-.18-.32-.02-.49.14-.65.14-.14.32-.37.47-.55.16-.18.21-.31.32-.52.11-.21.05-.39-.03-.55-.08-.16-.71-1.69-.97-2.32-.25-.61-.52-.53-.71-.54h-.61c-.21 0-.55.08-.84.39-.29.32-1.1 1.07-1.1 2.61s1.13 3.03 1.29 3.24c.16.21 2.23 3.36 5.39 4.71.75.32 1.34.51 1.8.65.76.24 1.45.2 1.99.12.61-.09 1.88-.76 2.14-1.49.26-.74.26-1.37.18-1.5-.08-.13-.29-.21-.61-.37Z" />
      </svg>
      <span>WhatsApp</span>
    </a>
  );
}

function MarketingNav({ pageBasePath = "/", activeSection = "", mobileMenuOpen = false, setMobileMenuOpen, onNavigate }) {
  const location = useLocation();
  const navSections = getLandingNavSections(getShellProductForPath(location.pathname));
  const headerTitle = getMarketingHeaderTitle(location.pathname);
  const showCurrentPageChip = Boolean(headerTitle && location.pathname !== "/projects");
  const closeMenu = () => {
    if (typeof setMobileMenuOpen === "function") setMobileMenuOpen(false);
    if (typeof onNavigate === "function") onNavigate();
  };
  const setOpen = (next) => {
    if (typeof setMobileMenuOpen === "function") setMobileMenuOpen(next);
  };

  return (
    <nav className={`vm-nav${mobileMenuOpen ? " is-open" : ""}`}>
      <div className="vm-nav-inner">
        <Link to="/" className="vm-nav-brand" onClick={closeMenu}>
          <img src="/assets/churpay-logo.png?v=20260509finalpng1" alt="Churpay" className="vm-nav-logo" />
        </Link>
        {showCurrentPageChip ? (
          <Link to={location.pathname} className="vm-nav-current" onClick={closeMenu} aria-current="page">
            {headerTitle}
          </Link>
        ) : null}
        <div className="vm-nav-links vm-desktop-only">
          {navSections.map((section) => (
            <Link
              key={section.id || section.to}
              to={getLandingNavTarget(section, pageBasePath)}
              className={isLandingNavActive(section, activeSection, location.pathname) ? "active" : ""}
              onClick={closeMenu}
            >
              {section.label}
            </Link>
          ))}
        </div>
        <div className="vm-nav-cta">
          <Link to="/members" className="vm-member-link vm-desktop-only" onClick={closeMenu}>Members</Link>
          <a href={ADMIN_PORTAL_URL} className="vm-member-link vm-desktop-only">Staff sign in</a>
          <Link to="/onboarding" className="btn btn-primary" onClick={closeMenu}>Start church setup</Link>
          <button
            type="button"
            className={`vm-mobile-menu-toggle vm-mobile-only${mobileMenuOpen ? " is-open" : ""}`}
            aria-expanded={mobileMenuOpen}
            aria-label="Toggle navigation"
            onClick={() => setOpen(!mobileMenuOpen)}
          >
            <span></span>
            <span></span>
            <span></span>
          </button>
        </div>
      </div>
      {mobileMenuOpen ? (
        <div className="vm-mobile-panel">
          {navSections.map((section) => (
            <Link key={section.id || section.to} to={getLandingNavTarget(section, pageBasePath)} onClick={closeMenu}>
              {section.label}
            </Link>
          ))}
          <Link to="/members" onClick={closeMenu}>Members &amp; giving</Link>
          <a href={ADMIN_PORTAL_URL}>Staff sign in</a>
          <Link to="/book-demo" onClick={closeMenu}>Book a demo</Link>
          <Link to="/onboarding" onClick={closeMenu}>Start church setup</Link>
        </div>
      ) : null}
    </nav>
  );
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

function formatEventDate(value) {
  if (!value) return "Date to be confirmed";
  const d = new Date(value);
  if (Number.isNaN(d.getTime())) return String(value);
  return d.toLocaleString("en-ZA", {
    day: "2-digit",
    month: "short",
    year: "numeric",
    hour: "2-digit",
    minute: "2-digit",
  });
}

function isEventWithinDays(value, days) {
  if (!value) return false;
  const d = new Date(value);
  if (Number.isNaN(d.getTime())) return false;
  const now = new Date();
  const end = new Date(now);
  end.setDate(now.getDate() + days);
  return d >= now && d <= end;
}

function formatRand(value) {
  const amount = Number(value || 0);
  if (!Number.isFinite(amount) || amount <= 0) return "Free registration";
  return `R${amount.toFixed(2)}`;
}

function buildJobShareUrl(job) {
  const slug = String(job?.slug || "").trim();
  const path = slug ? `/jobs/${encodeURIComponent(slug)}` : "/jobs";
  const base = String(API_BASE || "https://api.churpay.com").replace(/\/+$/, "");
  return `${base}${path}`;
}

function buildEventShareUrl(event) {
  const id = String(event?.id || "").trim();
  const base = String(API_BASE || "https://api.churpay.com").replace(/\/+$/, "");
  if (id) return `${base}/event-register.html?eventId=${encodeURIComponent(id)}`;
  const explicit = String(event?.publicRegistrationUrl || "").trim();
  if (/^https?:\/\//i.test(explicit)) return explicit;
  if (explicit) return `${base}${explicit.startsWith("/") ? "" : "/"}${explicit}`;
  return `${base}/event-register.html`;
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
      if (window.__CHURPAY_META_INIT__) return;
      window.__CHURPAY_META_INIT__ = true;
    };
    applyConsent();
    window.addEventListener("churpay-cookie-consent", applyConsent);
    return () => window.removeEventListener("churpay-cookie-consent", applyConsent);
  }, []);
}

function ExternalCta({ href, className, children, ...props }) {
  if (!href) {
    return (
      <span
        {...props}
        className={`${className} is-disabled`}
        role="link"
        aria-disabled="true"
        title={props.title || "Download link coming soon"}
      >
        {children}
      </span>
    );
  }

  return (
    <a {...props} href={href} className={className} target="_blank" rel="noreferrer">
      {children}
    </a>
  );
}

function StoreBadgeLinks({ className = "" }) {
  return (
    <div className={`store-badge-row ${className}`.trim()} aria-label="Download Churpay">
      <ExternalCta href={ANDROID_APP_LINK} className="store-badge-link" aria-label="Get Churpay on Google Play">
        <img src="/assets/app/google-play-badge.png" alt="Get it on Google Play" />
      </ExternalCta>
      <ExternalCta
        href={IOS_APP_LINK}
        className="store-badge-link store-badge-link--ios"
        aria-label={IOS_APP_LINK ? "Download Churpay on the App Store" : "Churpay on the App Store coming soon"}
      >
        <img src="/assets/app/app-store-badge.png" alt="Download on the App Store" />
        {!IOS_APP_LINK ? <span className="store-badge-status">Coming soon</span> : null}
      </ExternalCta>
    </div>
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

function VesselSiteFooter({ pageBasePath = "/" }) {
  return (
    <footer className="vm-footer">
      <div className="vm-container">
        <div className="vm-footer-inner">
          <div className="vm-footer-brand">
            <img src="/assets/churpay-logo-light.png?v=20260509finalpng1" alt="Churpay" className="vm-footer-logo" />
            <p>Giving for members. Operations for leaders. One platform built for South African churches.</p>
          </div>
          <div className="vm-footer-col">
            <h4>Product</h4>
            <Link to={`${pageBasePath}#products`}>ChurPay App</Link>
            <Link to={`${pageBasePath}#growth-features`}>ChurPay Growth</Link>
            <Link to={`${pageBasePath}#pricing`}>Pricing</Link>
            <Link to={`${pageBasePath}#security`}>Security</Link>
          </div>
          <div className="vm-footer-col">
            <h4>Churches</h4>
            <Link to="/onboarding">Start church setup</Link>
            <Link to="/book-demo">Book a Demo</Link>
            <Link to="/jobs">Church Jobs</Link>
            <a href={ADMIN_PORTAL_URL}>Admin Portal</a>
          </div>
          <div className="vm-footer-col">
            <h4>Company</h4>
            <Link to="/about">About</Link>
            <Link to="/careers">ChurPay Jobs</Link>
            <Link to="/contact">Contact</Link>
            <a href={WHATSAPP_LINK}>WhatsApp</a>
          </div>
        </div>
        <div className="vm-footer-bottom">
          <span>&copy; {new Date().getFullYear()} Churpay. All rights reserved.</span>
          <div>
            <Link to="/legal/privacy">Privacy Policy</Link>
            <Link to="/legal/terms">Terms of Service</Link>
            <Link to="/legal/acceptable-use">Acceptable Use</Link>
            <Link to="/paystack-review">Payment Review</Link>
          </div>
        </div>
      </div>
    </footer>
  );
}

function Layout({ children }) {
  const location = useLocation();
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);
  const [cookieConsent, setCookieConsent] = useState(() => getStoredCookieConsent());
  const [activeHomeSection, setActiveHomeSection] = useState("products");
  const [cookieBannerHeight, setCookieBannerHeight] = useState(0);
  const cookieBannerRef = useRef(null);
  const isAppRoute = location.pathname === "/app" || location.pathname.startsWith("/app/");
  const isStandaloneAccessRoute = isAppRoute || location.pathname === "/members";
  const isHomeRoute = isLandingRoutePath(location.pathname);
  const isSelfManagedVesselRoute = isHomeRoute;
  const activeShellProduct = getShellProductForPath(location.pathname);
  const landingNavSections = useMemo(() => getLandingNavSections(activeShellProduct), [activeShellProduct]);
  const landingNavSectionIds = useMemo(() => landingNavSections.map((item) => item.id), [landingNavSections]);
  const homeNavBasePath = isHomeRoute ? location.pathname : "/";

  useEffect(() => {
    setMobileMenuOpen(false);
  }, [location.pathname, location.hash]);

  useEffect(() => {
    if (typeof document === "undefined") return;
    const title = getPageTitleForPath(location.pathname);
    const description = getPageDescriptionForPath(location.pathname);
    const url = typeof window !== "undefined" ? window.location.href : "https://churpay.com";
    document.title = title;
    setMetaContent('meta[name="description"]', description);
    setMetaContent('meta[property="og:title"]', title);
    setMetaContent('meta[property="og:description"]', description);
    setMetaContent('meta[property="og:url"]', url);
    setMetaContent('meta[name="twitter:title"]', title);
    setMetaContent('meta[name="twitter:description"]', description);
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
    if (location.pathname === "/pricing" || location.pathname === "/security") {
      setActiveHomeSection(location.pathname.replace("/", ""));
      return;
    }
    setActiveHomeSection(landingNavSectionIds[0] || "");
  }, [isHomeRoute, landingNavSectionIds, location.hash, location.pathname]);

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
  const whatsappConsentOffset = showCookieBanner && cookieBannerHeight > 0 ? cookieBannerHeight + 28 : 0;

  useEffect(() => {
    if (!showCookieBanner) {
      setCookieBannerHeight(0);
      return undefined;
    }
    const banner = cookieBannerRef.current;
    if (!banner || typeof window === "undefined") return undefined;

    const updateBannerHeight = () => {
      setCookieBannerHeight(Math.ceil(banner.getBoundingClientRect().height));
    };

    updateBannerHeight();

    if (typeof ResizeObserver !== "undefined") {
      const observer = new ResizeObserver(updateBannerHeight);
      observer.observe(banner);
      return () => observer.disconnect();
    }

    window.addEventListener("resize", updateBannerHeight);
    return () => window.removeEventListener("resize", updateBannerHeight);
  }, [showCookieBanner]);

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

  if (isStandaloneAccessRoute) {
    return (
      <div className="site-shell app-shell">
        <main className="app-shell-main">{children}</main>
      </div>
    );
  }

  if (isSelfManagedVesselRoute) {
    return (
      <div className="site-shell vessel-shell">
        <main>{children}</main>
        <WhatsAppFloatingButton liftForConsent={showCookieBanner} consentOffset={whatsappConsentOffset} />
        {showCookieBanner ? (
          <aside ref={cookieBannerRef} className="cookie-banner" role="region" aria-label="Cookie consent">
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

  return (
    <div className={`site-shell vessel-shell${isHomeRoute ? "" : " vessel-shell--content"}`}>
      <MarketingNav
        pageBasePath={homeNavBasePath}
        activeSection={isHomeRoute ? activeHomeSection : ""}
        mobileMenuOpen={mobileMenuOpen}
        setMobileMenuOpen={setMobileMenuOpen}
      />

      <main>{children}</main>

      <VesselSiteFooter />
      <WhatsAppFloatingButton liftForConsent={showCookieBanner} consentOffset={whatsappConsentOffset} />
      {showCookieBanner ? (
        <aside ref={cookieBannerRef} className="cookie-banner" role="region" aria-label="Cookie consent">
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
  "Payments processed by Paystack",
  "Encrypted data in transit",
  "Strict role-based permissions",
  "Full audit logs",
  "Subscription access controls",
  "Secure webhook validation",
];

const HOME_MONEY_FLOW_STEPS = [
  "Member gives via ChurPay",
  "Paystack processes securely",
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
    question: "Which ChurPay tier should our church choose?",
    answer: "Starter is for churches with 0-99 members that need simple giving, projects, and church jobs. Growth is for 100-499 members and adds the church operating system: Church Life, communications, payroll, church-recorded cash ledger, expenses, recurring giving, statements, and budgets. Church+ is for 500+ members and adds governance, compliance, higher messaging allowance, priority onboarding, and priority support.",
  },
  {
    question: "What changes between Starter, Growth, and Church+?",
    answer: "The tiers build on each other. Starter supports 0-99 members at R2.50 + 1.5%, Growth supports 100-499 members at R2.50 + 1.25%, and Church+ supports 500+ members at R2.50 + 1%.",
  },
  {
    question: "Is our money safe?",
    answer: "Payments are processed by Paystack. ChurPay records transaction metadata and provides a full audit trail for church administrators.",
  },
  {
    question: "Can we move to another tier later?",
    answer: "Yes. A church can start with Starter or Growth and move up when membership, reporting, compliance, support, or onboarding needs grow. Moving up keeps the previous tier features and adds the next tier.",
  },
  {
    question: "Do members need to download an app?",
    answer: "Yes. Members use the native iOS and Android apps, while church teams use the admin portal on the web.",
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
      label: "Open Admin Portal",
    },
    secondaryCta: {
      to: "/growth",
      label: "View ChurPay Growth",
    },
    trustTags: ["QR Giving", "Recurring", "iOS + Android", "Fast checkout"],
    statusCardLabel: "Giving App Activity",
    statusBadge: "Live",
    statusMetrics: [
      { label: "Sunday Total", value: "R 8.4k" },
      { label: "Recurring", value: "24" },
      { label: "Funds", value: "6" },
    ],
    screenshot: "/assets/marketing/churpay-app-02-sign-in.png",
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

const CHURPAY_MARKETING_VIDEO_SRC = "/assets/marketing/churpay-ad.mp4";

const CHURPAY_MARKETING_SCREENS = [
  {
    id: "splash",
    flowLabel: "Open ChurPay",
    title: "Splash",
    copy: "Members instantly recognize the app and brand before continuing to give.",
    image: "/assets/marketing/churpay-app-01-splash.png",
    alt: "ChurPay splash screen in iPhone mockup showing logo and continue button",
  },
  {
    id: "sign-in",
    flowLabel: "Sign in",
    title: "Sign in",
    copy: "One secure sign in with phone, email, password, and Google.",
    image: "/assets/marketing/churpay-app-02-sign-in.png",
    alt: "ChurPay sign in iPhone screen with email or phone and password fields",
  },
  {
    id: "funds",
    flowLabel: "Choose a fund",
    title: "Choose fund",
    copy: "Members choose the right fund inside their church profile in seconds.",
    image: "/assets/marketing/churpay-app-03-funds.png",
    alt: "ChurPay giving home iPhone screen with church name and fund selection cards",
  },
  {
    id: "amount",
    flowLabel: "Enter an amount",
    title: "Enter amount",
    copy: "Quick amount chips and simple entry keep giving fast and focused.",
    image: "/assets/marketing/churpay-app-04-amount.png",
    alt: "ChurPay amount entry iPhone screen with selected fund and quick amount chips",
  },
  {
    id: "confirm",
    flowLabel: "Confirm payment",
    title: "Confirm payment",
    copy: "Before checkout, members review totals and choose Paystack, saved card, or recurring options.",
    image: "/assets/marketing/churpay-app-05-confirm.png",
    alt: "ChurPay confirm payment iPhone screen with fund, donation total, and Paystack actions",
  },
  {
    id: "cash-saved",
    flowLabel: "Record cash",
    title: "Record cash",
    copy: "Cash collections still become digital records for finance and receipts.",
    image: "/assets/marketing/churpay-app-06-cash-saved.png",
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
  "Paystack checkout with receipts and church records",
];

const GIVING_FAQS = [
  {
    question: "Do members need to download an app?",
    answer: "Yes. Members use the native iOS and Android apps, while church teams use the admin portal on the web.",
  },
  {
    question: "Can guests give without a long setup?",
    answer: "Yes. ChurPay is designed for quick member and guest giving with simple fund selection and fast checkout.",
  },
  {
    question: "How does payment security work?",
    answer: "Payments are processed securely by Paystack while ChurPay records the transaction details your church needs.",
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
    value: "30-day guided trial",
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

function VesselFeatureIcon({ name }) {
  const icon = String(name || "").trim().toLowerCase();
  const shared = {
    width: "18",
    height: "18",
    viewBox: "0 0 24 24",
    fill: "none",
    xmlns: "http://www.w3.org/2000/svg",
    "aria-hidden": "true",
  };
  const stroke = {
    stroke: "currentColor",
    strokeWidth: "1.8",
    strokeLinecap: "round",
    strokeLinejoin: "round",
  };

  if (icon === "funds") {
    return (
      <svg {...shared}>
        <path {...stroke} d="M12 3l7 4v10l-7 4-7-4V7l7-4z" />
      </svg>
    );
  }
  if (icon === "recurring") {
    return (
      <svg {...shared}>
        <path {...stroke} d="M12 5v14" />
        <path {...stroke} d="M5 12h14" />
      </svg>
    );
  }
  if (icon === "checkout") {
    return (
      <svg {...shared}>
        <rect {...stroke} x="5" y="7" width="14" height="10" rx="2.5" />
        <path {...stroke} d="M5 11h14" />
      </svg>
    );
  }
  if (icon === "qr") {
    return (
      <svg {...shared}>
        <rect {...stroke} x="5" y="5" width="14" height="14" rx="2" />
        <path {...stroke} d="M8 9h3M8 12h3M13 12h3M13 15h3" />
      </svg>
    );
  }
  if (icon === "profiles") {
    return (
      <svg {...shared}>
        <path {...stroke} d="M12 13a4 4 0 100-8 4 4 0 000 8z" />
        <path {...stroke} d="M6.5 19a5.5 5.5 0 0111 0" />
      </svg>
    );
  }
  if (icon === "finance") {
    return (
      <svg {...shared}>
        <path {...stroke} d="M6 17V11" />
        <path {...stroke} d="M12 17V7" />
        <path {...stroke} d="M18 17v-4" />
        <path {...stroke} d="M4.5 17.5h15" />
      </svg>
    );
  }
  if (icon === "members") {
    return (
      <svg {...shared}>
        <path {...stroke} d="M9 12a3 3 0 100-6 3 3 0 000 6z" />
        <path {...stroke} d="M16.5 11a2.5 2.5 0 100-5 2.5 2.5 0 000 5z" />
        <path {...stroke} d="M4.5 19a4.5 4.5 0 019 0" />
        <path {...stroke} d="M13.5 18.5c.3-2 1.6-3.4 3.8-4" />
      </svg>
    );
  }
  if (icon === "attendance") {
    return (
      <svg {...shared}>
        <rect {...stroke} x="5" y="6" width="14" height="13" rx="2.5" />
        <path {...stroke} d="M8 4v4M16 4v4M5 10h14" />
        <path {...stroke} d="M9 13h2M13 13h2M9 16h6" />
      </svg>
    );
  }
  if (icon === "volunteers") {
    return (
      <svg {...shared}>
        <path {...stroke} d="M12 14a3.5 3.5 0 100-7 3.5 3.5 0 000 7z" />
        <path {...stroke} d="M12 3v2M12 19v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M3 12h2M19 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4" />
      </svg>
    );
  }
  if (icon === "services") {
    return (
      <svg {...shared}>
        <path {...stroke} d="M6 8h12" />
        <path {...stroke} d="M6 12h12" />
        <path {...stroke} d="M6 16h8" />
        <path {...stroke} d="M6 5h12a1 1 0 011 1v12a1 1 0 01-1 1H6a1 1 0 01-1-1V6a1 1 0 011-1z" />
      </svg>
    );
  }
  if (icon === "insights") {
    return (
      <svg {...shared}>
        <path {...stroke} d="M5 17l4-4 3 2 6-7" />
        <path {...stroke} d="M5 19h14" />
      </svg>
    );
  }
  if (icon === "cash") {
    return (
      <svg {...shared}>
        <circle {...stroke} cx="12" cy="12" r="7" />
        <path {...stroke} d="M12 8.5v7M9.5 10.5c0-1 1-2 2.5-2s2.5.8 2.5 2-1 1.7-2.5 2-2.5 1-2.5 2 1 2 2.5 2 2.5-1 2.5-2" />
      </svg>
    );
  }
  return (
    <svg {...shared}>
      <circle {...stroke} cx="12" cy="12" r="7" />
    </svg>
  );
}

const VESSEL_GROWTH_FEATURES = [
  {
    icon: "finance",
    title: "Finance dashboard",
    copy: "See giving totals, fund movement, statements, and financial visibility in one clear operating layer.",
  },
  {
    icon: "members",
    title: "Member management",
    copy: "Keep profiles, households, pastoral context, and follow-up in one church record system.",
  },
  {
    icon: "attendance",
    title: "Attendance tracking",
    copy: "Capture services, headcounts, check-ins, and trends without spreadsheets and side lists.",
  },
  {
    icon: "volunteers",
    title: "Volunteer coordination",
    copy: "Run teams, schedules, reminders, and ministry coverage from a single shared workspace.",
  },
  {
    icon: "services",
    title: "Services & events",
    copy: "Plan services, manage events, and run real check-in workflows from one connected portal.",
  },
  {
    icon: "insights",
    title: "Growth insights",
    copy: "Turn giving, attendance, and engagement into simple reports leadership can actually use.",
  },
];

const VESSEL_GIVING_FEATURES = [
  {
    icon: "funds",
    title: "Fund selection",
    copy: "Members give to the right fund quickly with a clear, church-specific giving flow.",
  },
  {
    icon: "recurring",
    title: "Recurring giving",
    copy: "Set weekly, monthly, quarterly, or annual recurring gifts without extra admin steps.",
  },
  {
    icon: "checkout",
    title: "Paystack checkout",
    copy: "Secure payments, receipts, and reliable transaction records built around South African churches.",
  },
  {
    icon: "qr",
    title: "QR code giving",
    copy: "Display one QR code in service and let members jump straight into the right giving flow.",
  },
  {
    icon: "profiles",
    title: "Member profiles",
    copy: "Keep giving history, receipts, and church context in one profile members can trust.",
  },
  {
    icon: "cash",
    title: "Church cash ledger",
    copy: "Church staff record in-person cash gifts for internal reconciliation and audit visibility. ChurPay does not collect, hold, or move physical cash.",
  },
];

const VESSEL_FAQS = [
  {
    question: "How do Starter, Growth, and Church+ differ?",
    answer: "Starter covers 0-99 members with basic giving records, QR links, receipts, simple finance, basic statements, projects, and church jobs. Growth covers 100-499 members and adds Church Life, communications, payroll, church-recorded cash verification, expenses, recurring giving, statement import, budgets, care, attendance, and broadcasts. Church+ covers 500+ members and adds governance and compliance controls like pledges, 18A receipts in the church’s name for SARS-approved Part II donations only (not ordinary tithes), audit history, advanced exports, higher messaging allowance, priority onboarding, and priority support.",
  },
  {
    question: "Do members use the website?",
    answer: "Members can give from a secure church link in their browser without installing the app or creating an account. The iOS and Android apps add saved history, recurring giving, receipts, and the wider member experience. Church teams use the web admin portal.",
  },
  {
    question: "How does payment security work?",
    answer: "Payments are processed through Paystack while ChurPay records the transaction details and reporting your church needs.",
  },
  {
    question: "Can we start with giving and upgrade later?",
    answer: "Yes. Churches can start with Starter or Growth and move to Church+ when their member count grows, or when they need governance, compliance, stronger support, or priority onboarding.",
  },
  {
    question: "Is ChurPay built for South African churches?",
    answer: "Yes. ChurPay supports Rand-based giving, Paystack processing, and local church workflows from giving through operations.",
  },
];

const PLATFORM_TRUST_STATS = [
  { key: "southAfricanBuilt", value: "100%", amount: null, format: "text", label: "South African built" },
  { key: "popia", value: "POPIA", amount: null, format: "text", label: "Compliant by design" },
  { key: "paystack", value: "Paystack", amount: null, format: "text", label: "Payments via Paystack" },
  { key: "receipts18a", value: "Receipts", amount: null, format: "text", label: "In the church’s name" },
];

function formatCompactStatNumber(value) {
  const amount = Number(value || 0);
  if (!Number.isFinite(amount) || amount <= 0) return "0";
  if (amount >= 1_000_000) return `${(amount / 1_000_000).toFixed(1).replace(/\.0$/, "")}M+`;
  if (amount >= 1_000) return `${Math.floor(amount / 1_000)}k+`;
  return String(Math.round(amount));
}

function formatAnimatedStatValue(value, format, fallback) {
  if (value == null || !Number.isFinite(Number(value))) return fallback || "—";
  if (format === "zarCompact") {
    const amount = Number(value || 0);
    if (amount >= 1_000_000) return `R ${(amount / 1_000_000).toFixed(1).replace(/\.0$/, "")}M+`;
    if (amount >= 1_000) return `R ${Math.floor(amount / 1_000)}k+`;
    return `R ${Math.round(amount).toLocaleString("en-ZA")}`;
  }
  if (format === "percent") return `${Math.round(Number(value))}%`;
  const formatted = formatCompactStatNumber(value);
  if (format === "compactPlus" && formatted !== "0" && !formatted.endsWith("+")) return `${formatted}+`;
  return formatted;
}

function AnimatedPlatformStatValue({ stat, active }) {
  const isTextStat = stat.format === "text";
  const target = isTextStat ? NaN : Number(stat.amount);
  const [displayValue, setDisplayValue] = useState(() => (
    Number.isFinite(target)
      ? formatAnimatedStatValue(target, stat.format, stat.value)
      : stat.value
  ));

  useEffect(() => {
    if (isTextStat || !Number.isFinite(target)) {
      setDisplayValue(stat.value);
      return undefined;
    }
    if (!active) {
      setDisplayValue(formatAnimatedStatValue(target, stat.format, stat.value));
      return undefined;
    }
    const reduceMotion = window.matchMedia?.("(prefers-reduced-motion: reduce)")?.matches;
    if (reduceMotion) {
      setDisplayValue(formatAnimatedStatValue(target, stat.format, stat.value));
      return undefined;
    }

    let frame = 0;
    const start = performance.now();
    const duration = 2200;
    const animate = (now) => {
      const progress = Math.min((now - start) / duration, 1);
      const eased = 1 - Math.pow(1 - progress, 3);
      setDisplayValue(formatAnimatedStatValue(target * Math.max(eased, 0.2), stat.format, stat.value));
      if (progress < 1) frame = window.requestAnimationFrame(animate);
    };
    frame = window.requestAnimationFrame(animate);
    return () => window.cancelAnimationFrame(frame);
  }, [active, isTextStat, stat.format, stat.value, target]);

  return <span className="vm-stat-value">{displayValue}</span>;
}

function formatProjectMoney(value) {
  const n = Number(value || 0);
  return `R ${Number.isFinite(n) ? n.toFixed(2) : "0.00"}`;
}

function formatProjectMoneyCompact(value) {
  const n = Number(value || 0);
  if (!Number.isFinite(n)) return "R 0";
  if (Math.abs(n) >= 1_000_000) return `R ${(n / 1_000_000).toFixed(n >= 10_000_000 ? 0 : 1)}m`;
  if (Math.abs(n) >= 10_000) return `R ${Math.round(n / 1000)}k`;
  return `R ${n.toLocaleString("en-ZA", { maximumFractionDigits: n % 1 ? 2 : 0 })}`;
}

function buildProjectGivePath(project, options = false) {
  const joinCode = String(project?.joinCode || "").trim().toUpperCase();
  const fundCode = String(project?.fundCode || "").trim();
  if (!joinCode) return "/g/launch";
  const settings = typeof options === "boolean" ? { anonymous: options } : options || {};
  const params = new URLSearchParams();
  if (fundCode) params.set("fund", fundCode);
  if (project?.slug) params.set("project", String(project.slug));
  if (settings.story) params.set("story", "1");
  if (settings.itemId) params.set("item", String(settings.itemId));
  if (settings.anonymous) params.set("anonymous", "1");
  if (settings.amount) params.set("amount", String(settings.amount));
  if (settings.frequency && settings.frequency !== "once") params.set("frequency", settings.frequency);
  if (settings.coverFee === false) params.set("coverFee", "0");
  const qs = params.toString();
  return `/g/${encodeURIComponent(joinCode)}${qs ? `?${qs}` : ""}`;
}

function buildProjectShareUrl(project) {
  const path = buildProjectGivePath(project, { story: true });
  if (/^https?:\/\//i.test(path)) return path;
  const origin = typeof window !== "undefined" && window.location?.origin ? window.location.origin : "https://churpay.com";
  return `${origin}${path}`;
}

function getProjectImageUrl(project) {
  const images = Array.isArray(project?.imageUrls) ? project.imageUrls : [];
  return project?.coverImageUrl || images[0] || "";
}

function getProjectGallery(project) {
  const images = Array.isArray(project?.imageUrls) ? project.imageUrls : [];
  return [project?.coverImageUrl, ...images]
    .map((url) => String(url || "").trim())
    .filter(Boolean)
    .filter((url, index, list) => list.indexOf(url) === index);
}

function getShopItemPhotos(item) {
  const photos = Array.isArray(item?.photoUrls) ? item.photoUrls : [];
  return [...photos, item?.photoUrl]
    .map((url) => String(url || "").trim())
    .filter(Boolean)
    .filter((url, index, list) => list.indexOf(url) === index)
    .slice(0, 3);
}

function getShopItemStockSummary(item) {
  const variants = Array.isArray(item?.variants) ? item.variants : [];
  return variants.map((variant) => {
    const label = String(variant?.label || variant?.key || "Option");
    if (variant?.stock === null || typeof variant?.stock === "undefined") return label;
    const stock = Math.max(0, Number(variant.stock) || 0);
    return stock > 0 ? `${label} (${stock} left)` : `${label} (sold out)`;
  }).join(" · ");
}

function getProjectProgress(project) {
  const target = Number(project?.targetAmount || 0);
  const raised = Number(project?.raisedAmount || 0);
  const progress = target > 0 ? Math.max(0, Math.min(100, Math.round((raised / target) * 100))) : null;
  const hasTarget = target > 0;
  return { target, raised, progress, hasTarget };
}

function getProjectInitial(project) {
  return String(project?.churchName || project?.title || "C").trim().charAt(0).toUpperCase() || "C";
}

function getProjectDaysLabel(project) {
  if (!project?.endsAt) return "Open timeline";
  const endsAt = new Date(project.endsAt);
  if (Number.isNaN(endsAt.getTime())) return "Open timeline";
  const days = Math.ceil((endsAt.getTime() - Date.now()) / 86400000);
  if (days <= 0) return "Ends today";
  return `${days} day${days === 1 ? "" : "s"} left`;
}

function getProjectStatus(project) {
  const { progress, hasTarget } = getProjectProgress(project);
  if (hasTarget && progress >= 100) return "funded";
  if (!hasTarget) return "open";
  return "raising";
}

function getProjectStory(project) {
  return String(project?.story || project?.summary || "This project is open for giving through Churpay. Every gift is tracked to the linked church fund for reconciliation.").trim();
}

function ProjectModalShell({ children, title, onClose }) {
  const modalRef = useRef(null);

  useEffect(() => {
    const previous = document.body.style.overflow;
    document.body.style.overflow = "hidden";
    const closeButton = modalRef.current?.querySelector("[data-modal-close]");
    closeButton?.focus();
    const onKeyDown = (event) => {
      if (event.key === "Escape") onClose();
      if (event.key !== "Tab" || !modalRef.current) return;
      const focusable = Array.from(
        modalRef.current.querySelectorAll("a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex='-1'])")
      );
      if (!focusable.length) return;
      const first = focusable[0];
      const last = focusable[focusable.length - 1];
      if (event.shiftKey && document.activeElement === first) {
        event.preventDefault();
        last.focus();
      } else if (!event.shiftKey && document.activeElement === last) {
        event.preventDefault();
        first.focus();
      }
    };
    document.addEventListener("keydown", onKeyDown);
    return () => {
      document.body.style.overflow = previous;
      document.removeEventListener("keydown", onKeyDown);
    };
  }, [onClose]);

  return (
    <div className="pjm-scrim pjm-show" role="presentation" onMouseDown={(event) => event.target === event.currentTarget && onClose()}>
      <div ref={modalRef} className="pjm-modal" role="dialog" aria-modal="true" aria-label={title}>
        <button type="button" className="pjm-close" onClick={onClose} aria-label="Close" data-modal-close>
          <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.2" strokeLinecap="round" aria-hidden="true">
            <path d="M18 6 6 18M6 6l12 12" />
          </svg>
        </button>
        {children}
      </div>
    </div>
  );
}

function ProjectDetailModal({ project, onClose, onGive, onShare }) {
  const gallery = getProjectGallery(project);
  const [activeImage, setActiveImage] = useState(0);
  const { target, raised, progress, hasTarget } = getProjectProgress(project);
  const currentImage = gallery[activeImage] || "";
  const giverCount = Number(project?.giverCount || 0);

  useEffect(() => {
    setActiveImage(0);
  }, [project?.id, project?.slug]);

  return (
    <ProjectModalShell title={project?.title || "Project details"} onClose={onClose}>
      <div className="pjm-detail-grid">
        <div className="pjm-detail-media">
          {currentImage ? (
            <img className="pjm-detail-hero" src={currentImage} alt={`${project?.title || "Project"} cover`} />
          ) : (
            <div className="pjm-detail-fallback">{project?.title || "Project"}</div>
          )}
          {gallery.length > 1 ? (
            <div className="pjm-detail-thumbs">
              {gallery.map((image, index) => (
                <button
                  key={`${image}-${index}`}
                  type="button"
                  className={index === activeImage ? "active" : ""}
                  onClick={() => setActiveImage(index)}
                  aria-label={`Show project picture ${index + 1}`}
                >
                  <img src={image} alt="" loading="lazy" />
                </button>
              ))}
            </div>
          ) : null}
        </div>
        <div className="pjm-detail-body">
          <div className="pjm-church">
            <span className="pjm-avatar">{getProjectInitial(project)}</span>
            <span>{project?.churchName || "Churpay church"}</span>
          </div>
          <h2>{project?.title || "Church project"}</h2>
          <p className="pjm-story">{getProjectStory(project)}</p>
          <div className="pjm-stats">
            <div>
              <strong>{formatProjectMoneyCompact(raised)}</strong>
              <span>Raised</span>
            </div>
            <div>
              <strong>{hasTarget ? formatProjectMoneyCompact(target) : "Open"}</strong>
              <span>Target</span>
            </div>
            {giverCount > 0 ? (
              <div>
                <strong>{giverCount}</strong>
                <span>Givers</span>
              </div>
            ) : null}
          </div>
          <div className="pj-progress">
            <div className="pj-progress-top">
              <span>{hasTarget ? `${progress}% funded` : "Open-ended project"}</span>
              <span>{getProjectDaysLabel(project)}</span>
            </div>
            <div className="pj-bar">
              <i style={{ width: hasTarget ? `${progress}%` : "100%" }} />
            </div>
          </div>
          <div className="pjm-actions">
            <button type="button" className="pj-btn pj-btn-teal" onClick={() => onGive(project)}>
              Give to this project
            </button>
            <button type="button" className="pj-icon-btn" onClick={() => onShare(project)} aria-label="Share project">
              <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
                <circle cx="18" cy="5" r="3" />
                <circle cx="6" cy="12" r="3" />
                <circle cx="18" cy="19" r="3" />
                <path d="m8.6 13.5 6.8 4M15.4 6.5l-6.8 4" />
              </svg>
            </button>
          </div>
        </div>
      </div>
    </ProjectModalShell>
  );
}

function ProjectGiveModal({ project, onClose }) {
  const [amount, setAmount] = useState("100");
  const [anonymous, setAnonymous] = useState(false);
  const presets = [50, 100, 250, 500, 1000];
  const amountValue = Math.max(0, Number(String(amount).replace(/[^\d.]/g, "")) || 0);

  const continueToGiving = () => {
    window.location.href = buildProjectGivePath(project, {
      amount: amountValue || 100,
      anonymous,
    });
  };

  return (
    <ProjectModalShell title={`Give to ${project?.title || "project"}`} onClose={onClose}>
      <div className="pjm-give-pad">
        <div className="pjm-modal-mark">Secure giving</div>
        <div className="pjm-give-project">
          <p>{project?.churchName || "Churpay church"}</p>
          <h3>{project?.title || "Church project"}</h3>
        </div>
        <p className="pjm-field-label">Choose an amount</p>
        <div className="pjm-amounts">
          {presets.map((preset) => (
            <button
              key={preset}
              type="button"
              className={`pjm-amount${amountValue === preset ? " active" : ""}`}
              onClick={() => setAmount(String(preset))}
            >
              R {preset.toLocaleString("en-ZA")}
            </button>
          ))}
          <button type="button" className="pjm-amount" onClick={() => setAmount("")}>Other</button>
        </div>
        <label className="pjm-custom-amount">
          <span>R</span>
          <input value={amount} onChange={(event) => setAmount(event.target.value)} inputMode="numeric" aria-label="Custom amount" />
        </label>
        <label className="pjm-toggle-row">
          <span>
            <strong>Give anonymously</strong>
            <small>Your name will not appear to the public.</small>
          </span>
          <button type="button" className={`pjm-switch${anonymous ? " on" : ""}`} onClick={() => setAnonymous((value) => !value)} aria-pressed={anonymous}>
            <i />
          </button>
        </label>
        <button type="button" className="pj-btn pj-btn-teal pjm-give-cta" onClick={continueToGiving}>
          Continue to secure giving · {formatProjectMoneyCompact(amountValue || 100)}
        </button>
        <div className="pjm-trust">Secured by Churpay · powered by Paystack</div>
      </div>
    </ProjectModalShell>
  );
}

function ContentShareModal({
  modalTitle,
  heading,
  body,
  url,
  inputLabel,
  qrAlt,
  shareText,
  emailSubject,
  copyPromptLabel,
  onClose,
}) {
  const [copied, setCopied] = useState(false);
  const encodedUrl = encodeURIComponent(url);
  const text = String(shareText || heading || "Churpay").trim();
  const encodedText = encodeURIComponent(text);
  const encodedTextWithUrl = encodeURIComponent(`${text} ${url}`);
  const encodedEmailBody = encodeURIComponent(`${text}\n\n${url}`);
  const copy = async () => {
    try {
      if (typeof navigator === "undefined" || !navigator.clipboard?.writeText) throw new Error("clipboard unavailable");
      await navigator.clipboard.writeText(url);
      setCopied(true);
      setTimeout(() => setCopied(false), 1500);
    } catch (_err) {
      window.prompt(copyPromptLabel || "Copy this link", url);
    }
  };

  return (
    <ProjectModalShell title={modalTitle || heading || "Share"} onClose={onClose}>
      <div className="pjm-share-pad">
        <div className="pjm-modal-mark">Churpay</div>
        <h3>{heading || modalTitle || "Share this link"}</h3>
        <p>{body || "Scan or send the link."}</p>
        <img
          className="pjm-qr"
          src={`https://quickchart.io/qr?size=180&margin=1&text=${encodedUrl}`}
          alt={qrAlt || "QR code for this Churpay link"}
        />
        <div className="pjm-copy-field">
          <input value={url} readOnly aria-label={inputLabel || "Share URL"} />
          <button type="button" className={copied ? "done" : ""} onClick={copy}>{copied ? "Copied" : "Copy"}</button>
        </div>
        <div className="pjm-share-targets">
          <a href={`https://wa.me/?text=${encodedTextWithUrl}`} target="_blank" rel="noreferrer">WhatsApp</a>
          <a href={`https://www.facebook.com/sharer/sharer.php?u=${encodedUrl}`} target="_blank" rel="noreferrer">Facebook</a>
          <a href={`https://twitter.com/intent/tweet?text=${encodedText}&url=${encodedUrl}`} target="_blank" rel="noreferrer">X</a>
          <a href={`mailto:?subject=${encodeURIComponent(emailSubject || heading || "Churpay")}&body=${encodedEmailBody}`}>Email</a>
        </div>
      </div>
    </ProjectModalShell>
  );
}

function ProjectShareModal({ project, onClose }) {
  return (
    <ContentShareModal
      modalTitle="Share this project"
      heading="Share this project"
      body="Scan in church or send the link. Anyone can give in seconds."
      url={buildProjectShareUrl(project)}
      inputLabel="Project share URL"
      qrAlt={`QR code for ${project?.title || "project"}`}
      shareText={`Support ${project?.title || "this church project"} with ${project?.churchName || "Churpay"}`}
      emailSubject={project?.title || "Church project"}
      copyPromptLabel="Copy this project link"
      onClose={onClose}
    />
  );
}

function EventShareModal({ event, onClose }) {
  const title = event?.title || "Church event";
  return (
    <ContentShareModal
      modalTitle="Share this event"
      heading="Share this event"
      body={event?.isTicketed ? "Share the ticket link or let someone scan the QR code." : "Share the registration link or let someone scan the QR code."}
      url={buildEventShareUrl(event)}
      inputLabel="Event share URL"
      qrAlt={`QR code for ${title}`}
      shareText={`${event?.isTicketed ? "Buy tickets for" : "Register for"} ${title} with ${event?.churchName || "Churpay"}`}
      emailSubject={title}
      copyPromptLabel="Copy this event link"
      onClose={onClose}
    />
  );
}

function JobShareModal({ job, onClose }) {
  const title = job?.title || "Church role";
  return (
    <ContentShareModal
      modalTitle="Share this role"
      heading="Share this role"
      body="Send the role link or let someone scan the QR code."
      url={buildJobShareUrl(job)}
      inputLabel="Job share URL"
      qrAlt={`QR code for ${title}`}
      shareText={`View ${title} at ${job?.churchName || "Churpay"}`}
      emailSubject={title}
      copyPromptLabel="Copy this job link"
      onClose={onClose}
    />
  );
}

function ProjectGrid({ projects, onOpen, onGive }) {
  return (
    <div className="pj-grid">
      {projects.map((project, index) => {
        const imageUrl = getProjectImageUrl(project);
        const { target, raised, progress, hasTarget } = getProjectProgress(project);
        const status = getProjectStatus(project);
        return (
          <article key={project.id || project.slug || project.title} className={`pj-card${status === "open" ? " pj-card-open" : ""}`}>
            <button type="button" className="pj-card-open-btn" onClick={() => onOpen(project)} aria-label={`View ${project.title}`}>
              <div className="pj-card-photo">
              {imageUrl ? (
                <img src={imageUrl} alt={`${project.title || "Church project"} cover`} loading="lazy" />
              ) : (
                <div className={`pj-image-fallback slide-bg-${(index % 3) + 1}`}>{project.title || "Project"}</div>
              )}
              <span className={`pj-badge${status === "funded" ? " funded" : ""}`}>
                {status === "funded" ? "Funded" : status === "open" ? "Open target" : "Project"}
              </span>
            </div>
              <div className="pj-card-body">
                <div className="pj-card-church"><span />{project.churchName || "Churpay church"}</div>
                <h3>{project.title}</h3>
                {project.summary ? <p className="pj-card-desc">{project.summary}</p> : null}
                <div className="pj-card-mini">
                  <div className="pj-card-mini-top">
                    <span>{formatProjectMoneyCompact(raised)} <small>raised</small></span>
                    <strong>{hasTarget ? `${progress}%` : "Open"}</strong>
                  </div>
                  <div className="pj-bar">
                    <i style={{ width: hasTarget ? `${progress}%` : "100%" }} />
                  </div>
                  <div className="pj-card-foot">
                    <span>{hasTarget ? `${formatProjectMoneyCompact(target)} target` : "Open-ended project"}</span>
                  </div>
                </div>
              </div>
            </button>
            <button type="button" className="pj-card-give" onClick={() => onGive(project)}>Give</button>
          </article>
        );
      })}
    </div>
  );
}

function ProjectCarousel({ projects = [], onOpen, onGive }) {
  const featured = projects.slice(0, 8);
  const total = featured.length;
  const [current, setCurrent] = useState(0);
  const [paused, setPaused] = useState(false);

  const prev = () => setCurrent((c) => (c - 1 + total) % total);
  const next = () => setCurrent((c) => (c + 1) % total);

  useEffect(() => {
    if (paused || total <= 1) return;
    const id = setInterval(() => setCurrent((c) => (c + 1) % total), 4800);
    return () => clearInterval(id);
  }, [paused, total]);

  if (!total) return null;

  return (
    <section className="carousel-section">
      <div
        className="carousel-wrap"
        aria-label="Featured church projects"
        onMouseEnter={() => setPaused(true)}
        onMouseLeave={() => setPaused(false)}
      >
        <div className="carousel-track">
          {featured.map((project, i) => {
            const imageUrl = getProjectImageUrl(project);
            const { target, raised, progress, hasTarget } = getProjectProgress(project);
            return (
              <article
                key={project.id || project.slug || project.title}
                className={`carousel-slide${i === current ? " is-active" : ""}`}
                aria-hidden={i === current ? "false" : "true"}
              >
                <div
                  className="pj-carousel-open"
                  role="button"
                  tabIndex={i === current ? 0 : -1}
                  onClick={() => onOpen(project)}
                  onKeyDown={(event) => {
                    if (event.key === "Enter" || event.key === " ") {
                      event.preventDefault();
                      onOpen(project);
                    }
                  }}
                >
                  <div className="slide-poster">
                  {imageUrl ? (
                    <>
                      <img className="slide-poster-backdrop" src={imageUrl} alt="" loading="lazy" aria-hidden="true" />
                      <img className="slide-poster-main" src={imageUrl} alt={`${project.title || "Church project"} cover`} loading="lazy" />
                    </>
                  ) : (
                    <div className={`slide-poster-fallback slide-bg-${(i % 3) + 1}`}>
                      <div className="slide-poster-text">{project.title || "Project"}</div>
                    </div>
                  )}
                </div>
                <div className="slide-overlay" />
                <div className="slide-copy">
                  <span className="slide-church">{project.churchName || "Churpay church project"}</span>
                  <h2 className="slide-title">{project.title || "Church project"}</h2>
                  <div className="slide-meta">
                    <span className="slide-meta-item">
                      <svg className="slide-meta-icon" width="14" height="14" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24" aria-hidden="true">
                        <path d="M12 2v20M17 5H9.5a3.5 3.5 0 0 0 0 7H14a3.5 3.5 0 0 1 0 7H6" />
                      </svg>
                      {formatProjectMoney(raised)} raised
                    </span>
                    <span className="slide-meta-item">
                      <svg className="slide-meta-icon" width="14" height="14" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24" aria-hidden="true">
                        <path d="M3 12h18M12 3v18" />
                      </svg>
                      {hasTarget ? `${formatProjectMoney(target)} target` : "Open-ended project"}
                    </span>
                  </div>
                  <div className="pj-carousel-progress">
                    <div className="pj-carousel-progress-top">
                      <span>{hasTarget ? `${progress}% funded` : "Open-ended"}</span>
                      <span>{getProjectDaysLabel(project)}</span>
                    </div>
                    <div className="pj-bar"><i style={{ width: hasTarget ? `${progress}%` : "100%" }} /></div>
                  </div>
                  <div className="slide-actions">
                    <button type="button" className="btn-primary-slide" onClick={(event) => { event.stopPropagation(); onGive(project); }}>Give now</button>
                    <span className="btn-ghost-slide">Learn more</span>
                  </div>
                </div>
                </div>
              </article>
            );
          })}
        </div>
        {total > 1 && (
          <>
            <button className="carousel-arrow carousel-arrow--prev" onClick={prev} aria-label="Previous project">
              &#8249;
            </button>
            <button className="carousel-arrow carousel-arrow--next" onClick={next} aria-label="Next project">
              &#8250;
            </button>
            <div className="carousel-counter">
              <strong>{current + 1}</strong> / {total}
            </div>
            <div className="carousel-dots" role="tablist">
              {featured.map((_, i) => (
                <button
                  key={i}
                  role="tab"
                  aria-selected={i === current}
                  className={`carousel-dot${i === current ? " active" : ""}`}
                  onClick={() => setCurrent(i)}
                  aria-label={`Project ${i + 1}`}
                />
              ))}
            </div>
          </>
        )}
        <div className="carousel-progress">
          <div key={current} className="carousel-progress-bar" />
        </div>
      </div>
    </section>
  );
}

function ProjectsPage() {
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);
  const [projects, setProjects] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [projectsRequestId, setProjectsRequestId] = useState(0);
  const [projectFilter, setProjectFilter] = useState("ALL");
  const [projectSearch, setProjectSearch] = useState("");
  const [activeProject, setActiveProject] = useState(null);
  const [activeModal, setActiveModal] = useState(null);

  useEffect(() => {
    let cancelled = false;
    setLoading(true);
    setError("");
    fetch(`${API_BASE}/api/public/projects?limit=24`, { cache: "no-store" })
      .then((response) => (response.ok ? response.json() : Promise.reject(new Error("projects"))))
      .then((payload) => {
        if (cancelled) return;
        const rows = Array.isArray(payload?.projects) ? payload.projects : [];
        setProjects(rows.filter((project) => project?.title && project?.joinCode));
      })
      .catch(() => {
        if (!cancelled) {
          setProjects([]);
          setError("We could not load projects right now.");
        }
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [projectsRequestId]);

  const filteredProjects = useMemo(() => {
    const search = projectSearch.trim().toLowerCase();
    return projects.filter((project) => {
      const { target, raised, progress } = getProjectProgress(project);
      if (projectFilter === "RAISING" && target > 0 && raised >= target) return false;
      if (projectFilter === "FUNDED" && progress !== 100) return false;
      if (projectFilter === "OPEN" && target > 0) return false;
      if (search) {
        const haystack = [project?.title, project?.churchName, project?.summary]
          .filter(Boolean)
          .join(" ")
          .toLowerCase();
        if (!haystack.includes(search)) return false;
      }
      return true;
    });
  }, [projectFilter, projectSearch, projects]);

  const projectStats = useMemo(() => {
    const totalRaised = projects.reduce((sum, project) => sum + Number(project?.raisedAmount || 0), 0);
    const funded = projects.filter((project) => getProjectStatus(project) === "funded").length;
    return { totalRaised, active: projects.length, funded };
  }, [projects]);

  const openModal = (project, modal = "detail") => {
    setActiveProject(project);
    setActiveModal(modal);
  };
  const closeModal = () => setActiveModal(null);
  const openGivingPage = (project) => {
    window.location.href = buildProjectGivePath(project);
  };
  const submitProjectSearch = (event) => {
    event.preventDefault();
  };
  const retryProjects = () => {
    setProjectsRequestId((current) => current + 1);
  };

  return (
    <div className="vm-page vm-projects-page pj-page">
      <MarketingNav
        pageBasePath="/"
        activeSection="projects"
        mobileMenuOpen={mobileMenuOpen}
        setMobileMenuOpen={setMobileMenuOpen}
      />
      <main>
        <section className="pj-wrap pj-head">
          <div>
            <p className="pj-eyebrow">Projects · Live from Churpay churches</p>
            <h1>Give to what your church is <span>building.</span></h1>
            <p className="pj-lead">Real projects, real targets, real receipts. Every rand is tracked from your tap to the ministry it funds.</p>
          </div>
          {projects.length ? (
            <div className="pj-stats" aria-label="Project stats">
              <div>
                <strong>{formatProjectMoneyCompact(projectStats.totalRaised)}</strong>
                <span>raised across<br />all projects</span>
              </div>
              <div>
                <strong>{projectStats.active}</strong>
                <span>active projects<br />on Churpay</span>
              </div>
              <div>
                <strong>{projectStats.funded}</strong>
                <span>fully funded<br />projects</span>
              </div>
            </div>
          ) : null}
        </section>
        {(loading || error || (!loading && !error && !projects.length)) ? (
          <section className="pj-grid-section">
            <div className="pj-wrap">
            {loading ? <p className="vm-projects-state">Loading approved projects...</p> : null}
            {!loading && error ? (
              <div className="pj-error-card" role="status">
                <span className="pj-error-icon" aria-hidden="true">
                  <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2">
                    <path d="M12 9v4" />
                    <path d="M12 17h.01" />
                    <circle cx="12" cy="12" r="9" />
                  </svg>
                </span>
                <p>{error}</p>
                <button type="button" className="btn btn-primary" onClick={retryProjects}>Try again</button>
              </div>
            ) : null}
            {!loading && !error && !projects.length ? (
              <p className="vm-projects-state">No approved public projects are live yet.</p>
            ) : null}
            </div>
          </section>
        ) : null}
        {projects.length ? (
          <>
            <ProjectCarousel projects={projects} onOpen={(project) => openModal(project, "detail")} onGive={openGivingPage} />
            <div className="pj-filterbar">
              <div className="pj-filter-inner" aria-label="Project filters">
                <div className="pj-pills">
                  {[
                    ["ALL", "All projects"],
                    ["RAISING", "Still raising"],
                    ["FUNDED", "Funded"],
                    ["OPEN", "Open target"],
                  ].map(([value, label]) => (
                    <button
                      key={value}
                      type="button"
                      className={`pj-pill${projectFilter === value ? " active" : ""}`}
                      onClick={() => setProjectFilter(value)}
                    >
                      {label}
                    </button>
                  ))}
                </div>
                <div className="pj-filter-right">
                  <span className="pj-filter-count">{filteredProjects.length} projects</span>
                  <form className="pj-search" onSubmit={submitProjectSearch} role="search">
                    <button type="submit" className="pj-search-icon" aria-label="Search projects">
                      <svg width="14" height="14" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24" aria-hidden="true">
                      <circle cx="11" cy="11" r="8" />
                      <line x1="21" y1="21" x2="16.65" y2="16.65" />
                      </svg>
                    </button>
                    <input
                      value={projectSearch}
                      onChange={(event) => setProjectSearch(event.target.value)}
                      placeholder="Church, project, or purpose..."
                      aria-label="Search projects"
                    />
                    {projectSearch ? (
                      <button type="button" className="pj-search-clear" onClick={() => setProjectSearch("")} aria-label="Clear project search">
                        ×
                      </button>
                    ) : null}
                  </form>
                </div>
              </div>
            </div>
            <section className="pj-grid-section">
              <div className="pj-wrap">
                <div className="pj-section-label"><span>Featured &amp; active</span><i /></div>
                {filteredProjects.length ? (
                  <ProjectGrid
                    projects={filteredProjects}
                    onOpen={(project) => openModal(project, "detail")}
                    onGive={openGivingPage}
                  />
                ) : (
                  <p className="vm-projects-state">No projects match this filter.</p>
                )}
              </div>
            </section>
          </>
        ) : null}
      </main>
      {activeProject && activeModal === "detail" ? (
        <ProjectDetailModal
          project={activeProject}
          onClose={closeModal}
          onGive={openGivingPage}
          onShare={(project) => openModal(project, "share")}
        />
      ) : null}
      {activeProject && activeModal === "share" ? <ProjectShareModal project={activeProject} onClose={closeModal} /> : null}
    </div>
  );
}

function FundraisingShopPage() {
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);
  const [items, setItems] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [requestId, setRequestId] = useState(0);
  const [search, setSearch] = useState("");

  useEffect(() => {
    let cancelled = false;
    setLoading(true);
    setError("");
    fetch(`${API_BASE}/api/public/fundraising-shop/items?limit=60`, { cache: "no-store" })
      .then((response) => (response.ok ? response.json() : Promise.reject(new Error("shop"))))
      .then((payload) => {
        if (cancelled) return;
        const rows = Array.isArray(payload?.items) ? payload.items : [];
        setItems(rows.filter((item) => item?.id && item?.name && item?.joinCode));
      })
      .catch(() => {
        if (!cancelled) {
          setItems([]);
          setError("We could not load the fundraising shop right now.");
        }
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [requestId]);

  const filteredItems = useMemo(() => {
    const query = search.trim().toLowerCase();
    if (!query) return items;
    return items.filter((item) => [item?.name, item?.description, item?.churchName]
      .filter(Boolean)
      .join(" ")
      .toLowerCase()
      .includes(query));
  }, [items, search]);

  const openItem = (item) => {
    const joinCode = encodeURIComponent(String(item?.joinCode || "").trim());
    const itemId = encodeURIComponent(String(item?.id || "").trim());
    window.location.href = `/g/${joinCode}?shop=1&item=${itemId}&v=20260717shop4`;
  };

  return (
    <div className="vm-page pj-page fs-page">
      <MarketingNav
        pageBasePath="/"
        activeSection="shop"
        mobileMenuOpen={mobileMenuOpen}
        setMobileMenuOpen={setMobileMenuOpen}
      />
      <main>
        <section className="pj-wrap fs-head">
          <div className="fs-head-copy">
            <p className="pj-eyebrow">Fundraising shop · Verified churches</p>
            <h1>Buy something.<br /><span>Build something.</span></h1>
            <p className="pj-lead">Buy directly from church fundraising shops. The product price you see already includes Churpay processing fees.</p>
          </div>
          <div className="fs-head-note">
            <strong>{items.length || "—"}</strong>
            <span>products sold by verified churches</span>
            <small>Secure checkout powered by Churpay</small>
          </div>
        </section>

        <div className="fs-switch-wrap">
          <nav className="pj-wrap fs-switch" aria-label="Projects and fundraising shop">
            <Link to="/projects">Projects</Link>
            <Link to="/shop" className="active" aria-current="page">Fundraising shop</Link>
          </nav>
        </div>

        <section className="fs-catalogue">
          <div className="pj-wrap">
            <div className="fs-toolbar">
              <div>
                <p className="pj-eyebrow">Available now</p>
                <h2>Shop by impact</h2>
              </div>
              {items.length ? (
                <label className="fs-search">
                  <span className="sr-only">Search the fundraising shop</span>
                  <svg width="17" height="17" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24" aria-hidden="true">
                    <circle cx="11" cy="11" r="8" />
                    <line x1="21" y1="21" x2="16.65" y2="16.65" />
                  </svg>
                  <input value={search} onChange={(event) => setSearch(event.target.value)} placeholder="Product or church" />
                  {search ? <button type="button" onClick={() => setSearch("")} aria-label="Clear shop search">×</button> : null}
                </label>
              ) : null}
            </div>

            {loading ? <p className="vm-projects-state">Loading products...</p> : null}
            {!loading && error ? (
              <div className="pj-error-card" role="status">
                <span className="pj-error-icon" aria-hidden="true">
                  <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2"><path d="M12 9v4" /><path d="M12 17h.01" /><circle cx="12" cy="12" r="9" /></svg>
                </span>
                <p>{error}</p>
                <button type="button" className="btn btn-primary" onClick={() => setRequestId((current) => current + 1)}>Try again</button>
              </div>
            ) : null}
            {!loading && !error && !items.length ? <p className="vm-projects-state">No fundraising products are live yet.</p> : null}
            {!loading && !error && items.length && !filteredItems.length ? <p className="vm-projects-state">No products match your search.</p> : null}

            {filteredItems.length ? (
              <div className="fs-grid">
                {filteredItems.map((item, index) => {
                  const photos = getShopItemPhotos(item);
                  const stock = getShopItemStockSummary(item);
                  return (
                    <article className="fs-product" key={item.id}>
                      <button type="button" className="fs-product-open" onClick={() => openItem(item)} aria-label={`View and buy ${item.name}`}>
                        <span className="fs-product-media">
                          {photos[0] ? <img src={photos[0]} alt={item.name} loading="lazy" /> : <span className={`fs-product-fallback slide-bg-${(index % 3) + 1}`}>{item.name}</span>}
                          {photos.length > 1 ? <small>{photos.length} photos</small> : null}
                        </span>
                        <span className="fs-product-copy">
                          <span className="fs-product-project">Fundraising product</span>
                          <strong>{item.name}</strong>
                          <span className="fs-product-church">{item.churchName || "Churpay church"}</span>
                          {item.description ? <span className="fs-product-description">{item.description}</span> : null}
                          {stock ? <span className="fs-product-stock">{stock}</span> : <span className="fs-product-stock">One size</span>}
                          <span className="fs-product-foot">
                            <b>{formatProjectMoney(item.customerPrice ?? item.price)}</b>
                            <i>View &amp; buy <span aria-hidden="true">→</span></i>
                          </span>
                        </span>
                      </button>
                    </article>
                  );
                })}
              </div>
            ) : null}
          </div>
        </section>
      </main>
    </div>
  );
}

function EventPosterGrid({ events = [], onShare }) {
  return (
    <div className="events-grid">
      {events.map((event, index) => {
        const poster = String(event?.posterDataUrl || event?.posterUrl || "").trim();
        const registerUrl = buildEventShareUrl(event);
        const description = String(event?.description || "").trim();
        const venue = String(event?.venue || event?.churchName || "").trim();
        return (
          <article key={event?.id} className={`event-card${index === 0 ? " event-card--featured" : ""}`}>
            <a className="event-card-main" href={registerUrl}>
              <div className="event-poster">
                {poster ? (
                  <img src={poster} alt={`${event?.title || "Church event"} poster`} loading="lazy" />
                ) : (
                  <div className={`event-poster-fallback slide-bg-${(index % 3) + 1}`}>{event?.title || "Event"}</div>
                )}
                <span className={`event-badge ${event?.isTicketed ? "badge-ticketed" : "badge-free"}`}>
                  {event?.isTicketed ? "Ticketed" : "Free"}
                </span>
              </div>
              <div className="event-body">
                <span className="event-church">{event?.churchName || "Churpay church event"}</span>
                <h3 className="event-title">{event?.title || "Church event"}</h3>
                <p className="event-meta">{formatEventDate(event?.startsAt)}</p>
                {venue ? <p className="event-meta">{venue}</p> : null}
                {description ? <p className="event-desc">{description.length > 130 ? `${description.slice(0, 127)}...` : description}</p> : null}
                <div className="event-footer">
                  <span className="event-price">{event?.isTicketed ? formatRand(event?.price) : "Free"}</span>
                  <span className="event-cta-chip">{event?.isTicketed ? "Buy ticket" : "Register"}</span>
                </div>
              </div>
            </a>
            <div className="event-share-row">
              <button type="button" className="event-share-btn" onClick={() => onShare?.(event)}>
                Share
              </button>
            </div>
          </article>
        );
      })}
    </div>
  );
}

function EventPosterCarousel({ events = [] }) {
  const featured = events.slice(0, 8);
  const total = featured.length;
  const [current, setCurrent] = useState(0);
  const [paused, setPaused] = useState(false);

  const prev = () => setCurrent((c) => (c - 1 + total) % total);
  const next = () => setCurrent((c) => (c + 1) % total);

  useEffect(() => {
    if (paused || total <= 1) return;
    const id = setInterval(() => setCurrent((c) => (c + 1) % total), 4800);
    return () => clearInterval(id);
  }, [paused, total]);

  if (!total) return null;

  return (
    <section className="carousel-section">
      <div
        className="carousel-wrap"
        aria-label="Featured event posters"
        onMouseEnter={() => setPaused(true)}
        onMouseLeave={() => setPaused(false)}
      >
        <div className="carousel-track">
          {featured.map((event, i) => {
            const poster = String(event?.posterDataUrl || event?.posterUrl || "").trim();
            const registerUrl = buildEventShareUrl(event);
            const venue = String(event?.venue || event?.churchName || "").trim();
            return (
              <a
                key={event?.id}
                className={`carousel-slide${i === current ? " is-active" : ""}`}
                href={registerUrl}
                tabIndex={i === current ? 0 : -1}
              >
                <div className="slide-poster">
                  {poster ? (
                    <img src={poster} alt={`${event?.title || "Church event"} poster`} loading="lazy" />
                  ) : (
                    <div className={`slide-poster-fallback slide-bg-${(i % 3) + 1}`}>
                      <div className="slide-poster-text">{event?.title || "Event"}</div>
                    </div>
                  )}
                </div>
                <div className="slide-overlay" />
                <div className="slide-copy">
                  <span className="slide-church">{event?.churchName || "Churpay church event"}</span>
                  <h2 className="slide-title">{event?.title || "Church event"}</h2>
                  <div className="slide-meta">
                    <span className="slide-meta-item">
                      <svg className="slide-meta-icon" width="14" height="14" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24" aria-hidden="true">
                        <rect x="3" y="4" width="18" height="18" rx="2" />
                        <path d="M16 2v4M8 2v4M3 10h18" />
                      </svg>
                      {formatEventDate(event?.startsAt)}
                    </span>
                    {venue ? (
                      <span className="slide-meta-item">
                        <svg className="slide-meta-icon" width="14" height="14" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24" aria-hidden="true">
                          <path d="M20 10c0 5-8 12-8 12S4 15 4 10a8 8 0 1 1 16 0Z" />
                          <circle cx="12" cy="10" r="3" />
                        </svg>
                        {venue}
                      </span>
                    ) : null}
                  </div>
                  <div className="slide-actions">
                    <span className="btn-primary-slide">{event?.isTicketed ? `Buy ticket - ${formatRand(event?.price)}` : "Register - Free"}</span>
                    <span className="btn-ghost-slide">Learn more</span>
                  </div>
                </div>
              </a>
            );
          })}
        </div>
        {total > 1 && (
          <>
            <button className="carousel-arrow carousel-arrow--prev" onClick={prev} aria-label="Previous event">
              &#8249;
            </button>
            <button className="carousel-arrow carousel-arrow--next" onClick={next} aria-label="Next event">
              &#8250;
            </button>
            <div className="carousel-counter">
              <strong>{current + 1}</strong> / {total}
            </div>
            <div className="carousel-dots" role="tablist">
              {featured.map((_, i) => (
                <button
                  key={i}
                  role="tab"
                  aria-selected={i === current}
                  className={`carousel-dot${i === current ? " active" : ""}`}
                  onClick={() => setCurrent(i)}
                  aria-label={`Event ${i + 1}`}
                />
              ))}
            </div>
          </>
        )}
        <div className="carousel-progress">
          <div key={current} className="carousel-progress-bar" />
        </div>
      </div>
    </section>
  );
}

function EventsPage() {
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);
  const [events, setEvents] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [eventFilter, setEventFilter] = useState("ALL");
  const [eventSearch, setEventSearch] = useState("");
  const [shareEvent, setShareEvent] = useState(null);

  useEffect(() => {
    let cancelled = false;
    setLoading(true);
    setError("");
    fetch(`${API_BASE}/api/public/church-life/events?limit=60`, { cache: "no-store" })
      .then((response) => (response.ok ? response.json() : Promise.reject(new Error("events"))))
      .then((payload) => {
        if (cancelled) return;
        const rows = Array.isArray(payload?.events) ? payload.events : [];
        setEvents(rows.filter((event) => event?.id && event?.title));
      })
      .catch(() => {
        if (!cancelled) setError("We could not load events right now.");
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, []);

  const filteredEvents = useMemo(() => {
    const search = eventSearch.trim().toLowerCase();
    return events.filter((event) => {
      if (eventFilter === "TICKETED" && !event?.isTicketed) return false;
      if (eventFilter === "FREE" && event?.isTicketed) return false;
      if (eventFilter === "WEEK" && !isEventWithinDays(event?.startsAt, 7)) return false;
      if (eventFilter === "MONTH" && !isEventWithinDays(event?.startsAt, 31)) return false;
      if (search) {
        const haystack = [event?.title, event?.churchName, event?.venue, event?.description]
          .filter(Boolean)
          .join(" ")
          .toLowerCase();
        if (!haystack.includes(search)) return false;
      }
      return true;
    });
  }, [eventFilter, eventSearch, events]);

  return (
    <div className="vm-page vm-events-page">
      <MarketingNav
        pageBasePath="/"
        activeSection="events"
        mobileMenuOpen={mobileMenuOpen}
        setMobileMenuOpen={setMobileMenuOpen}
      />
      <main>
        {(loading || error || (!loading && !error && !events.length)) ? (
          <section className="events-section">
            <div className="events-inner">
              {loading ? <p className="vm-projects-state">Loading upcoming events...</p> : null}
              {!loading && error ? <p className="vm-projects-state">{error}</p> : null}
              {!loading && !error && !events.length ? <p className="vm-projects-state">No public events are live yet.</p> : null}
            </div>
          </section>
        ) : null}
        {events.length ? (
          <>
            <EventPosterCarousel events={events} />
            <div className="filter-section">
              <div className="filter-inner" aria-label="Event filters">
                <div className="filter-pills">
                  {[
                    ["ALL", "All events"],
                    ["TICKETED", "Ticketed"],
                    ["FREE", "Free"],
                    ["WEEK", "This week"],
                    ["MONTH", "This month"],
                  ].map(([value, label]) => (
                    <button
                      key={value}
                      type="button"
                      className={`filter-pill${eventFilter === value ? " active" : ""}`}
                      onClick={() => setEventFilter(value)}
                    >
                      {label}
                    </button>
                  ))}
                </div>
                <div className="filter-right">
                  <span className="filter-count">{filteredEvents.length} events</span>
                  <label className="search-wrap">
                    <svg width="14" height="14" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24" aria-hidden="true">
                      <circle cx="11" cy="11" r="8" />
                      <line x1="21" y1="21" x2="16.65" y2="16.65" />
                    </svg>
                    <input
                      value={eventSearch}
                      onChange={(event) => setEventSearch(event.target.value)}
                      placeholder="Church, event, or venue..."
                      aria-label="Search events"
                    />
                  </label>
                </div>
              </div>
            </div>
              <section className="events-section">
                <div className="events-inner">
                  <p className="section-label">Featured &amp; upcoming</p>
                  {filteredEvents.length ? (
                    <EventPosterGrid events={filteredEvents} onShare={setShareEvent} />
                  ) : (
                    <p className="vm-projects-state">No events match this filter.</p>
                  )}
                </div>
              </section>
            </>
        ) : null}
          </main>
      {shareEvent ? <EventShareModal event={shareEvent} onClose={() => setShareEvent(null)} /> : null}
    </div>
  );
}

function VesselMarketingPage({ initialSection = "" }) {
  const location = useLocation();
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);
  const [platformStats, setPlatformStats] = useState([]);
  const [featuredChurchLogos, setFeaturedChurchLogos] = useState([]);
  const [statsInView, setStatsInView] = useState(false);
  const statsSectionRef = useRef(null);
  const pageBasePath = ["/growth", "/pricing", "/security"].includes(location.pathname) ? location.pathname : "/";

  useEffect(() => {
    const targetId = String(location.hash || "").replace(/^#/, "").trim() || String(initialSection || "").trim();
    if (!targetId) {
      window.scrollTo({ top: 0, behavior: "auto" });
      return;
    }
    const timer = window.setTimeout(() => {
      const node = document.getElementById(targetId);
      if (!node) return;
      const top = node.getBoundingClientRect().top + window.scrollY - HEADER_SCROLL_OFFSET;
      window.scrollTo({ top: Math.max(top, 0), behavior: "auto" });
    }, 0);
    return () => window.clearTimeout(timer);
  }, [initialSection, location.hash, location.pathname]);

  useEffect(() => {
    let cancelled = false;
    const loadStats = () => {
      fetch(`${API_BASE}/api/public/platform-stats`, { cache: "no-store" })
        .then((response) => (response.ok ? response.json() : null))
        .then((payload) => {
          if (cancelled) return;
          const nextStats = normalizePlatformStats(payload?.stats);
          setPlatformStats(nextStats);
        })
        .catch(() => {
          if (!cancelled) setPlatformStats([]);
        });
    };
    loadStats();
    const timer = window.setInterval(loadStats, 300000);
    return () => {
      cancelled = true;
      window.clearInterval(timer);
    };
  }, []);

  useEffect(() => {
    const node = statsSectionRef.current;
    if (!node || typeof IntersectionObserver === "undefined") {
      setStatsInView(true);
      return undefined;
    }
    const observer = new IntersectionObserver(
      ([entry]) => {
        if (entry?.isIntersecting) setStatsInView(true);
      },
      { threshold: 0.35 }
    );
    observer.observe(node);
    return () => observer.disconnect();
  }, []);

  useEffect(() => {
    let cancelled = false;
    fetch(`${API_BASE}/api/public/churches/logos?limit=18`, { cache: "no-store" })
      .then((response) => (response.ok ? response.json() : null))
      .then((payload) => {
        if (cancelled) return;
        const rows = Array.isArray(payload?.churches) ? payload.churches : [];
        const logos = rows
          .map((church) => ({
            id: String(church?.id || church?.name || "").trim(),
            name: String(church?.name || "Churpay church").trim(),
            logoUrl: String(church?.logoUrl || "").trim(),
          }))
          .filter((church) => church.id && church.logoUrl);
        setFeaturedChurchLogos(logos);
      })
      .catch(() => {
        if (!cancelled) setFeaturedChurchLogos([]);
      });
    return () => {
      cancelled = true;
    };
  }, []);

  const activeMarketingSection = String(location.hash || "").replace(/^#/, "").trim()
    || String(initialSection || "").trim()
    || (location.pathname === "/pricing" ? "pricing" : location.pathname === "/security" ? "security" : "products");
  const showChurchLogoStrip = featuredChurchLogos.length > 0;
  const showBankVision = location.pathname === "/";

  return (
    <div className="vm-page">
      <MarketingNav
        pageBasePath={pageBasePath}
        activeSection={activeMarketingSection}
        mobileMenuOpen={mobileMenuOpen}
        setMobileMenuOpen={setMobileMenuOpen}
      />

      {showBankVision ? (
        <section className="vm-hero vm-bank-hero" id="top">
          <div className="vm-bank-hero-media" aria-hidden="true">
            <picture>
              <source srcSet="/assets/marketing/churpay-hero-member.webp?v=20260529webp1" type="image/webp" />
              <img src="/assets/marketing/churpay-hero-member.jpg?v=20260509web1" alt="" />
            </picture>
          </div>
          <div className="vm-bank-hero-orbits" aria-hidden="true"></div>
          <div className="vm-container">
            <div className="vm-bank-hero-copy">
              <span className="vm-hero-kicker">ChurPay · Live product</span>
              <h1>Giving software for South African churches.</h1>
              <p className="vm-bank-hero-lead">Church giving and a church operating system — starting with South African churches.</p>
              <p className="vm-bank-hero-detail">Today, ChurPay is giving software plus a church OS. Payments are processed by Paystack. The church is the merchant of record.</p>
              <div className="vm-bank-hero-actions">
                <Link to="/onboarding" className="btn btn-primary">Start 30-Day Trial</Link>
                <a href="#vision" className="vm-bank-text-link">See how it works <span aria-hidden="true">→</span></a>
              </div>
              <StoreBadgeLinks className="vm-bank-hero-store" />
            </div>
          </div>
          <p className="vm-bank-hero-disclosure">ChurPay is not a bank. Paystack processes payments. Settlement is to the church’s verified bank account.</p>
        </section>
      ) : (
        <section className="vm-hero">
          <div className="vm-container">
            <div className="vm-hero-grid">
              <div className="vm-hero-copy">
                <span className="vm-hero-kicker">Church giving, made simple</span>
                <h1>Give fast. Run church smarter.</h1>
                <p className="vm-hero-lead">ChurPay gives members a clean app for tithes, offerings, and receipts. ChurPay Growth gives leaders one workspace for finance, people, services, and care.</p>
                <StoreBadgeLinks className="vm-hero-store" />
                <div className="vm-hero-actions">
                  <Link to="/onboarding" className="btn btn-ghost">Start 30-Day Trial</Link>
                  <a href={ADMIN_PORTAL_URL} className="btn btn-ghost">Staff sign in</a>
                </div>
                <div className="vm-hero-trust">
                  <span>Secure checkout</span>
                  <span>Android live now</span>
                  <span>iPhone live now</span>
                  <span>Church records</span>
                  <span>Growth workspace</span>
                </div>
              </div>
              <div className="vm-hero-visual vm-hero-visual--photo" aria-label="A member using ChurPay on a phone">
                <picture>
                  <source srcSet="/assets/marketing/churpay-hero-member.webp?v=20260529webp1" type="image/webp" />
                  <img
                    src="/assets/marketing/churpay-hero-member.jpg?v=20260509web1"
                    alt="A smiling member using ChurPay on a phone"
                    className="vm-hero-person"
                  />
                </picture>
                <div className="vm-hero-payment-card vm-card-received">
                  <span>Giving received</span>
                  <strong>R 2,400</strong>
                  <em>General Tithe · Today</em>
                </div>
                <div className="vm-hero-payment-card vm-card-users">
                  <strong>175</strong>
                  <span>Checked in this Sunday</span>
                </div>
                <div className="vm-hero-voucher">
                  <strong>30 days</strong>
                  <span>free Growth trial</span>
                </div>
              </div>
            </div>
          </div>
        </section>
      )}

      {showBankVision ? (
        <section className="vm-bank-vision" id="vision">
          <div className="vm-container">
            <div className="vm-bank-vision-story">
              <div className="vm-bank-vision-copy">
                <div className="vm-bank-vision-head">
                  <span className="vm-bank-vision-label">Why this matters</span>
                  <h2>Churches already have bank accounts. They rarely have giving software and records built for Sunday.</h2>
                </div>
                <p className="vm-bank-vision-intro">Offerings should land in the church’s own bank account, with a clean record of who gave and to which fund.</p>
              </div>
              <figure className="vm-bank-vision-figure">
                <img
                  src="/assets/marketing/churpay-vision-stewardship.png?v=20260721vision1"
                  alt="A pastor and church treasurer reviewing financial records and plans for a community project"
                  loading="lazy"
                  decoding="async"
                />
              </figure>
            </div>
            <div className="vm-bank-vision-steps" aria-label="The Churpay vision journey">
              <article>
                <span>01 · Today</span>
                <h3>Giving software and church records</h3>
                <p>Giving, payments, records and church operations in one trusted platform.</p>
              </article>
              <article>
                <span>02 · Next</span>
                <h3>Make churches finance-ready</h3>
                <p>Better records, clearer visibility and stronger financial readiness.</p>
              </article>
              <article>
                <span>03 · The workspace</span>
                <h3>One church workspace</h3>
                <p>A church workspace for giving records, people, and operations.</p>
              </article>
            </div>
          </div>
        </section>
      ) : null}

      {showChurchLogoStrip ? (
        <section className="vm-church-logo-strip" aria-label="Churches use Churpay">
          <div className="vm-container">
            <p>Churches use Churpay</p>
            <div className="vm-church-logo-row">
              {featuredChurchLogos.map((church) => (
                <div key={church.id} className="vm-church-logo-item" title={church.name || "Churpay church"}>
                  <img src={church.logoUrl} alt={church.name || "Churpay church"} loading="lazy" />
                  <span>{church.name || "Churpay church"}</span>
                </div>
              ))}
            </div>
          </div>
        </section>
      ) : null}

      <section className="vm-section vm-giving-video" id="how-giving-works" aria-label="How giving works">
        <div className="vm-container">
          <div className="vm-section-head">
            <span className="vm-section-index">How it works</span>
            <h2>See how giving works.</h2>
            <p>From a tap to a confirmed gift — watch a member give in seconds.</p>
          </div>
          <div className="vm-giving-video-frame">
            <video
              className="vm-giving-video-el"
              src="/assets/marketing/how-giving-works.mp4?v=20260627"
              poster="/assets/marketing/how-giving-works-poster.jpg?v=20260627"
              autoPlay
              muted
              loop
              playsInline
              preload="metadata"
              aria-label="A member giving through Churpay"
            />
          </div>
        </div>
      </section>

      <section className="vm-section" id="products">
        <div className="vm-container">
          <div className="vm-section-head">
            <span className="vm-section-index">01</span>
            <h2>Three plans. One connected platform.</h2>
            <p>Churches can start simple, then move into deeper operations as their team, reporting, and support needs grow.</p>
          </div>
          <div className="vm-split-grid vm-product-tier-grid" aria-label="Churpay products">
            {[
              {
                title: "ChurPay Starter",
                kicker: "Free monthly plan",
                fee: "R2.50 + 1.5%",
                copy: "Basic giving for churches with 0-99 members that want QR links, receipts, member records, a simple finance overview, projects, and church jobs.",
                features: ["0-99 members", "Giving app", "QR links", "Receipts", "Member directory", "Projects", "Church jobs"],
                cta: "Open ChurPay",
                href: ADMIN_PORTAL_URL,
              },
              {
                title: "ChurPay Growth",
                kicker: "R499/mo after trial",
                fee: "R2.50 + 1.25%",
                copy: "Everything in Starter, plus the church operating system for churches with 100-499 members: Church Life, comms, payroll, recurring giving, statements, budgets, care, attendance, and broadcasts.",
                features: ["100-499 members", "Everything in Starter", "Church Life", "Comms", "Payroll", "Recurring giving", "Statements and budgets", "Care and attendance"],
                cta: "Start 30-Day Trial",
                to: "/onboarding",
                featured: true,
              },
              {
                title: "ChurPay Church+",
                kicker: "For larger ministry teams",
                fee: "R2.50 + 1%",
                copy: "Everything in Growth, plus 500+ member capacity, governance controls, 18A receipt files in the PBO’s name only for SARS-approved Part II donations — not for ordinary tithes, audit history, advanced exports, priority onboarding, and priority support.",
                features: ["500+ members", "Everything in Growth", "Pledges", "18A receipts in the church’s name (Part II only)", "Audit history", "Advanced exports", "Priority support"],
                cta: "Talk to ChurPay",
                to: "/contact",
              },
            ].map((product) => (
              <article className={`vm-split-card vm-product-tier-card${product.featured ? " vm-split-card--accent" : ""}`} key={product.title}>
                <span className="vm-split-kicker">{product.kicker}</span>
                <h3>{product.title}</h3>
                <p>{product.copy}</p>
                <div className="vm-product-tier-fee">
                  <span>Platform fee</span>
                  <strong>{product.fee}</strong>
                </div>
                <ul className="vm-split-list">
                  {product.features.map((feature) => (
                    <li key={feature}>{feature}</li>
                  ))}
                </ul>
                {product.to ? (
                  <Link to={product.to} className="btn btn-primary">{product.cta}</Link>
                ) : (
                  <a href={product.href} className="btn btn-primary">{product.cta}</a>
                )}
              </article>
            ))}
          </div>
        </div>
      </section>

      <section className="vm-section" id="growth-features">
        <div className="vm-container">
          <div className="vm-section-head">
            <span className="vm-section-index">02</span>
            <h2>Run the church from one connected workspace.</h2>
            <p>Bring giving, people, attendance, and financial records into one church workspace. Keep specialist worship planning alongside Churpay when your team needs it.</p>
          </div>
          <div className="vm-features-grid">
            {VESSEL_GROWTH_FEATURES.map((item) => (
              <article key={item.title} className="vm-feature-card">
                <div className="vm-feature-icon">
                  <VesselFeatureIcon name={item.icon} />
                </div>
                <h3>{item.title}</h3>
                <p>{item.copy}</p>
              </article>
            ))}
          </div>
        </div>
      </section>

      {platformStats.length ? (
        <section className="vm-stats-section" ref={statsSectionRef}>
          <div className="vm-container">
            <div className="vm-stats-grid">
              {platformStats.map((item) => (
                <div key={item.key} className="vm-stat-item">
                  <AnimatedPlatformStatValue stat={item} active={statsInView} />
                  <span className="vm-stat-label">{item.label}</span>
                </div>
              ))}
            </div>
          </div>
        </section>
      ) : null}

      <section className="vm-section" id="giving-features">
        <div className="vm-container">
          <div className="vm-section-head">
            <span className="vm-section-index">03</span>
            <h2>Everything giving needs, nothing it doesn&apos;t.</h2>
            <p>ChurPay stays focused on giving so members never get confused by features they don&apos;t use.</p>
          </div>
          <div className="vm-features-grid">
            {VESSEL_GIVING_FEATURES.map((item) => (
              <article key={item.title} className="vm-feature-card">
                <div className="vm-feature-icon">
                  <VesselFeatureIcon name={item.icon} />
                </div>
                <h3>{item.title}</h3>
                <p>{item.copy}</p>
              </article>
            ))}
          </div>
        </div>
      </section>

      <section className="vm-section vm-security-section" id="security">
        <div className="vm-container">
          <div className="vm-section-head">
            <span className="vm-section-index">04</span>
            <h2>Security, payments, and governance stay connected.</h2>
            <p>Growth only works when permissions, audit history, and giving records stay in the same workspace. Money settles via Paystack to the church’s bank.</p>
          </div>
          <div className="vm-security-grid">
            <ul className="vm-security-list">
              <li>Paystack processes cards as a PCI DSS Level 1 provider. ChurPay never stores PAN or CVV.</li>
              <li>Role-based access for pastors, finance, and admin</li>
              <li>Encrypted credentials and session management</li>
              <li>Audit trail for every financial action</li>
              <li>Two-factor authentication for admin access</li>
              <li>Data hosted on secure South African infrastructure</li>
            </ul>
            <ol className="vm-money-flow">
              <li>Member opens Churpay and selects a fund</li>
              <li>Amount confirmed and sent to Paystack checkout</li>
              <li>Paystack processes payment with card, EFT, Capitec Pay, QR, or enabled local methods</li>
              <li>Webhook confirms transaction to Churpay API</li>
              <li>Church admin sees live giving dashboard update</li>
              <li>Member receives receipt and giving history entry</li>
            </ol>
          </div>
        </div>
      </section>

      <section className="vm-section" id="pricing">
        <div className="vm-container">
          <div className="vm-section-head">
            <span className="vm-section-index">05</span>
            <h2>Choose the plan. See the fee.</h2>
            <p>Each plan combines its monthly price with the matching Churpay platform fee, so churches can compare Starter, Growth, and Church+ clearly.</p>
          </div>
          <div className="vm-plan-grid" aria-label="Churpay pricing tiers">
            {PLATFORM_FEE_TIERS.map((tier) => (
              <article className={`vm-plan-card${tier.plan === "Growth" ? " vm-plan-card--featured" : ""}`} key={tier.plan}>
                {tier.plan === "Growth" ? <span className="vm-plan-badge">Recommended</span> : null}
                <div className="vm-plan-card-head">
                  <span>{tier.bestFor}</span>
                  <h3>{tier.plan}</h3>
                </div>
                <div className="vm-plan-price">
                  <strong>{tier.price}</strong>
                  <span>{tier.annual}</span>
                </div>
                <div className="vm-plan-fee">
                  <span>Churpay platform fee</span>
                  <strong>{tier.fee}</strong>
                  <em>{tier.example}</em>
                </div>
                <ul>
                  {(tier.featureList || []).map((feature) => (
                    <li key={feature}>{feature}</li>
                  ))}
                </ul>
              </article>
            ))}
          </div>
          <div className="vm-pricing-actions">
            <Link to="/onboarding" className="btn btn-primary">Start 30-Day Growth Trial</Link>
            <p>30-day trial first. No setup fees. Paystack processing fees are separate: local card payments are 2.9% + R1 excluding VAT; Capitec Pay and Ozow EFT are 2% with no flat fee.</p>
          </div>
        </div>
      </section>

      <section className="vm-section">
        <div className="vm-container">
          <div className="vm-section-head">
            <span className="vm-section-index">06</span>
            <h2>Frequently asked questions</h2>
          </div>
          <div className="vm-faq-list">
            {VESSEL_FAQS.map((faq, index) => (
              <details key={faq.question} className="vm-faq-item" open={index === 0}>
                <summary>{faq.question}</summary>
                <p>{faq.answer}</p>
              </details>
            ))}
          </div>
        </div>
      </section>

      <section className="vm-final-cta">
        <div className="vm-container">
          <h2>Ready to run your church<br />from one platform?</h2>
          <div className="vm-final-actions">
            <a href={ADMIN_PORTAL_URL} className="btn btn-primary">Staff sign in</a>
            <Link to="/onboarding" className="btn btn-ghost">Start 30-Day Trial</Link>
          </div>
          <p>Members give in ChurPay. Leaders operate in ChurPay Growth. Start free today.</p>
        </div>
      </section>

      <VesselSiteFooter pageBasePath={pageBasePath} />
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
            <Link className="btn btn-primary" to="/onboarding">Start 30-Day Growth Trial</Link>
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
            <p>Growth only works when permissions, audit history, and giving records stay in the same workspace. Money settles via Paystack to the church’s bank.</p>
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
          <h2>Choose the plan. See the fee.</h2>
          <p>Each plan combines its monthly price and platform fee so churches can compare Starter, Growth, and Church+ in one place.</p>
        </div>
        <div className="home-v3-pricing-grid">
          {PLATFORM_FEE_TIERS.map((tier) => (
            <article className={`home-v3-pricing-tile${tier.plan === "Growth" ? " home-v3-pricing-tile--featured" : ""}`} key={tier.plan}>
              <h3>{tier.plan}</h3>
              <p>{tier.price}</p>
              <span>{tier.fee} platform fee · {tier.example}</span>
            </article>
          ))}
        </div>
        <div className="home-v3-pricing-actions">
          <Link to="/onboarding" className="btn btn-primary">Start 30-Day Trial</Link>
          <p>30-day trial first. Paystack processing fees are separate.</p>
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
            <Link to="/onboarding" className="btn btn-primary">Start 30-Day Trial</Link>
            <Link to="/book-demo" className="btn btn-ghost">Book a Demo</Link>
          </div>
          <p>One platform. Clear governance. Real growth visibility.</p>
        </div>
      </section>

      <aside className="home-v3-mobile-cta" aria-label="Start 30-day growth trial">
        <Link className="btn btn-primary" to="/onboarding">Start 30-Day Growth Trial</Link>
      </aside>
    </div>
  );
}

function MemberAccessPage() {
  return <VesselContentPage eyebrow="Members" title="Your church, with you" lead="Open Churpay to give, see church activities and manage your profile." actions={<><a className="btn btn-primary" href={`${API_BASE.replace(/\/$/, "")}/member/`}>Continue in browser</a><a className="btn btn-secondary" href="churpay://">Open Churpay</a><a className="btn btn-secondary" href={IOS_APP_LINK}>iPhone</a><a className="btn btn-secondary" href={ANDROID_APP_LINK}>Android</a></>}><p>Church staff can <a href={ADMIN_PORTAL_URL}>open the staff portal</a>.</p></VesselContentPage>;
}

function AppHubPage() {
  const location = useLocation();
  const query = new URLSearchParams(location.search);
  const churchCode = (query.get("joinCode") || query.get("church") || "").trim();
  const givingQuery = new URLSearchParams();
  ["fund", "project", "amount"].forEach((key) => { if (query.get(key)) givingQuery.set(key, query.get(key)); });
  const givingTarget = (churchCode ? `/g/${encodeURIComponent(churchCode)}` : "/give") + (givingQuery.size ? `?${givingQuery}` : "");
  return (
    <div className="member-entry">
    <header className="member-entry-header"><Link to="/" aria-label="Churpay home"><img src="/assets/churpay-logo.png?v=20260509finalpng1" alt="Churpay" /></Link><Link to="/contact">Get help</Link></header>
    <VesselContentPage className="member-access-page" eyebrow="For members" title="Your church. Your giving." lead="Give securely in your browser, or use the Churpay app for church life and giving history."
      actions={<><Link className="btn btn-primary" to={givingTarget}>Give to a church</Link><a className="btn btn-ghost" href={ADMIN_PORTAL_URL}>Staff sign in</a></>}>
      <div className="member-access-layout">
        <div><h2>Take your church with you</h2><p>Open Churpay on your phone to find your church, view receipts, and stay connected.</p><StoreBadgeLinks /></div>
        <div><h2>Have a church link?</h2><p>Use the giving link or QR code from your church. Confirm the church and fund before you continue.</p><Link to="/contact">Get help accessing your church</Link></div>
      </div>
    </VesselContentPage>
    </div>
  );
}

function VesselContentPage({ eyebrow = "Churpay", title, lead, actions = null, className = "", children = null }) {
  return (
    <div className="vm-page">
      <section className={`vm-section vc-page ${className}`.trim()}>
        <div className="vm-container">
          <div className="vc-page-head">
            <span className="vm-section-index">{eyebrow}</span>
            <h1>{title}</h1>
            {lead ? <p className="lead">{lead}</p> : null}
            {actions ? <div className="vc-page-actions">{actions}</div> : null}
          </div>
          {children ? <div className="vc-page-body">{children}</div> : null}
        </div>
      </section>
    </div>
  );
}

function ChurchesPage() {
  return (
    <VesselContentPage
      eyebrow="Churches"
      title="For Churches"
      lead="From onboarding to reconciliation, Churpay gives your team full control with less admin work."
      actions={<Link to="/onboarding" className="btn btn-primary">Start church onboarding</Link>}
    >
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
    </VesselContentPage>
  );
}

function ChurchOnboardingPage() {
  const location = useLocation();
  const onboardingSearchParams = useMemo(() => new URLSearchParams(location.search || ""), [location.search]);
  const urlRequestId = (onboardingSearchParams.get("requestId") || "").trim();
  const trackingOnly = !!urlRequestId;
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
  const [churchAddressLine1, setChurchAddressLine1] = useState("");
  const [churchAddressLine2, setChurchAddressLine2] = useState("");
  const [churchCity, setChurchCity] = useState("");
  const [churchProvince, setChurchProvince] = useState("");
  const [churchPostalCode, setChurchPostalCode] = useState("");
  const [churchCountry, setChurchCountry] = useState("South Africa");
  const [churchContactName, setChurchContactName] = useState("");
  const [churchContactPhone, setChurchContactPhone] = useState("");
  const [churchContactEmail, setChurchContactEmail] = useState("");
  const [pastorFullName, setPastorFullName] = useState("");
  const [pastorPhone, setPastorPhone] = useState("");
  const [pastorEmail, setPastorEmail] = useState("");
  const [serviceSchedule, setServiceSchedule] = useState(() =>
    DEFAULT_CHURCH_SERVICE_SCHEDULE.map((row) => ({ ...row }))
  );
  const [requestedJoinCode, setRequestedJoinCode] = useState("");
  const [joinCodeLoading, setJoinCodeLoading] = useState(false);
  const [joinCodeError, setJoinCodeError] = useState("");
  const [adminFullName, setAdminFullName] = useState("");
  const [adminPhone, setAdminPhone] = useState("");
  const [adminEmail, setAdminEmail] = useState("");
  const [adminEmailConfirm, setAdminEmailConfirm] = useState("");
  const [adminPassword, setAdminPassword] = useState("");
  const [adminPasswordConfirm, setAdminPasswordConfirm] = useState("");
  const [churchSizeCategory, setChurchSizeCategory] = useState("");
  const [subscriptionPlanCode, setSubscriptionPlanCode] = useState("GROWTH_MONTHLY");
  const [activatePayments, setActivatePayments] = useState(true);
  const [settlementBankName, setSettlementBankName] = useState("");
  const [settlementAccountName, setSettlementAccountName] = useState("");
  const [settlementAccountNumber, setSettlementAccountNumber] = useState("");
  const [settlementBranchCode, setSettlementBranchCode] = useState("");
  const [settlementAccountType, setSettlementAccountType] = useState("Current");
  const [settlementBanks, setSettlementBanks] = useState([]);
  const [settlementBanksLoading, setSettlementBanksLoading] = useState(false);
  const [settlementBanksError, setSettlementBanksError] = useState("");
  const [launchFunds, setLaunchFunds] = useState(["general", "tithe"]);
  const [confirmBankProofFreshness, setConfirmBankProofFreshness] = useState(false);
  const [representativeAuthorityType, setRepresentativeAuthorityType] = useState("listed_on_registration");
  const [confirmRepresentativeAuthority, setConfirmRepresentativeAuthority] = useState(false);
  const [acceptTerms, setAcceptTerms] = useState(false);
  const [acceptCookies, setAcceptCookies] = useState(false);
  const [step, setStep] = useState(1);
  const [draftNote, setDraftNote] = useState("");

  useEffect(() => {
    if (!churchSizeCategory) return;
    setSubscriptionPlanCode((current) => {
      const allowed = ONBOARDING_GROWTH_PLAN_OPTIONS.some(
        (plan) => plan.code === current && plan.sizeCategory === churchSizeCategory
      );
      return allowed ? current : planCodeForChurchSizeCategory(churchSizeCategory);
    });
  }, [churchSizeCategory]);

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

  useEffect(() => {
    if (!activatePayments || settlementBanks.length || settlementBanksLoading) return undefined;

    let active = true;
    setSettlementBanksLoading(true);
    setSettlementBanksError("");
    fetch(`${API_BASE}/api/public/settlement-banks`, { method: "GET", cache: "force-cache" })
      .then(async (response) => {
        const raw = await response.text();
        const json = parseJsonSafe(raw);
        if (!response.ok) throw new Error(json?.error || "Could not load settlement banks");
        return Array.isArray(json?.banks) ? json.banks : [];
      })
      .then((banks) => {
        if (!active) return;
        setSettlementBanks(banks);
      })
      .catch((err) => {
        if (!active) return;
        setSettlementBanksError(err?.message || "Settlement bank list is not available.");
      })
      .finally(() => {
        if (active) setSettlementBanksLoading(false);
      });

    return () => {
      active = false;
    };
  }, [activatePayments, settlementBanks.length, settlementBanksLoading]);

  const ONBOARDING_DRAFT_KEY = "churpay_onboarding_draft_v1";

  useEffect(() => {
    if (trackingOnly) return;
    let raw = null;
    try {
      raw = window.localStorage.getItem(ONBOARDING_DRAFT_KEY);
    } catch {
      raw = null;
    }
    if (!raw) return;
    let d = null;
    try {
      d = JSON.parse(raw);
    } catch {
      return;
    }
    if (!d || typeof d !== "object") return;
    const apply = (value, setter) => {
      if (value !== undefined && value !== null) setter(value);
    };
    apply(d.churchName, setChurchName);
    apply(d.churchAddressLine1, setChurchAddressLine1);
    apply(d.churchAddressLine2, setChurchAddressLine2);
    apply(d.churchCity, setChurchCity);
    apply(d.churchProvince, setChurchProvince);
    apply(d.churchPostalCode, setChurchPostalCode);
    apply(d.churchCountry, setChurchCountry);
    apply(d.churchContactName, setChurchContactName);
    apply(d.churchContactPhone, setChurchContactPhone);
    apply(d.churchContactEmail, setChurchContactEmail);
    apply(d.pastorFullName, setPastorFullName);
    apply(d.pastorPhone, setPastorPhone);
    apply(d.pastorEmail, setPastorEmail);
    apply(Array.isArray(d.serviceSchedule) && d.serviceSchedule.length ? d.serviceSchedule : undefined, setServiceSchedule);
    apply(d.adminFullName, setAdminFullName);
    apply(d.adminPhone, setAdminPhone);
    apply(d.adminEmail, setAdminEmail);
    apply(d.adminEmailConfirm, setAdminEmailConfirm);
    apply(d.churchSizeCategory, setChurchSizeCategory);
    apply(d.subscriptionPlanCode, setSubscriptionPlanCode);
    apply(typeof d.activatePayments === "boolean" ? d.activatePayments : undefined, setActivatePayments);
    apply(d.settlementBankName, setSettlementBankName);
    apply(d.settlementAccountName, setSettlementAccountName);
    apply(d.settlementBranchCode, setSettlementBranchCode);
    apply(d.settlementAccountType, setSettlementAccountType);
    apply(Array.isArray(d.launchFunds) ? d.launchFunds : undefined, setLaunchFunds);
    apply(d.representativeAuthorityType, setRepresentativeAuthorityType);
    setDraftNote("We restored your saved draft. Re-upload your documents and re-enter your password to finish.");
  }, [trackingOnly]);

  async function onSubmit(event) {
    event.preventDefault();
    const formEl = event.currentTarget;
    const form = new FormData(formEl);

    const normalizedChurchName = churchName.trim();
    const normalizedChurchAddressLine1 = churchAddressLine1.trim();
    const normalizedChurchAddressLine2 = churchAddressLine2.trim();
    const normalizedChurchCity = churchCity.trim();
    const normalizedChurchProvince = churchProvince.trim();
    const normalizedChurchPostalCode = churchPostalCode.trim();
    const normalizedChurchCountry = churchCountry.trim() || "South Africa";
    const normalizedChurchContactName = churchContactName.trim();
    const normalizedChurchContactPhone = churchContactPhone.trim();
    const normalizedChurchContactEmail = churchContactEmail.trim().toLowerCase();
    const normalizedPastorFullName = pastorFullName.trim();
    const normalizedPastorPhone = pastorPhone.trim();
    const normalizedPastorEmail = pastorEmail.trim().toLowerCase();
    const normalizedServiceSchedule = serviceSchedule.map((row) => ({
      serviceName: String(row?.serviceName || "").trim(),
      dayOfWeek: Number(row?.dayOfWeek),
      startTime: String(row?.startTime || "").trim(),
      durationMinutes: Number(row?.durationMinutes || 120),
      timezone: "Africa/Johannesburg",
      active: true,
      autoCreate: true,
    }));
    const normalizedJoinCode = requestedJoinCode.trim();
    const normalizedAdminFullName = adminFullName.trim();
    const normalizedAdminPhone = adminPhone.trim();
    const normalizedAdminEmail = adminEmail.trim().toLowerCase();
    const normalizedAdminEmailConfirm = adminEmailConfirm.trim().toLowerCase();
    const normalizedChurchSizeCategory = CHURCH_SIZE_CATEGORY_OPTIONS.some((option) => option.code === churchSizeCategory)
      ? churchSizeCategory
      : "";
    let normalizedSubscriptionPlanCode = normalizeOnboardingPlanCode(subscriptionPlanCode);
    const planMatchesSize = ONBOARDING_GROWTH_PLAN_OPTIONS.some(
      (plan) => plan.code === normalizedSubscriptionPlanCode && plan.sizeCategory === normalizedChurchSizeCategory
    );
    if (normalizedChurchSizeCategory && !planMatchesSize) {
      normalizedSubscriptionPlanCode = planCodeForChurchSizeCategory(normalizedChurchSizeCategory);
    }
    const normalizedSettlementBankName = settlementBankName.trim();
    const normalizedSettlementAccountName = settlementAccountName.trim();
    const normalizedSettlementAccountNumber = settlementAccountNumber.trim().replace(/\s+/g, "");
    const normalizedSettlementBranchCode = settlementBranchCode.trim().replace(/\s+/g, "");
    const normalizedSettlementAccountType = settlementAccountType.trim() || "Current";
    const cipcDocument = form.get("cipcDocument");
    const bankProofDocument = form.get("bankProofDocument");
    const churchLogoDocument = form.get("churchLogoDocument");
    const representativeIdDocument = form.get("representativeIdDocument");
    const proofOfAddressDocument = form.get("proofOfAddressDocument");
    const representativeAuthorizationDocument = form.get("representativeAuthorizationDocument");
    const normalizedRepresentativeAuthorityType =
      representativeAuthorityType === "authorized_by_resolution"
        ? "authorized_by_resolution"
        : "listed_on_registration";

    if (!normalizedChurchName || !normalizedAdminFullName || !normalizedAdminPhone || !normalizedAdminEmail) {
      setStatus({ type: "error", message: "Complete all required onboarding fields.", requestId: "" });
      return;
    }
    if (
      !normalizedChurchAddressLine1 ||
      !normalizedChurchCity ||
      !normalizedChurchProvince ||
      !normalizedChurchCountry ||
      !normalizedChurchContactName ||
      !normalizedChurchContactPhone ||
      !normalizedChurchContactEmail ||
      !normalizedPastorFullName ||
      !normalizedPastorPhone ||
      !normalizedPastorEmail
    ) {
      setStatus({ type: "error", message: "Complete the church address, church contact, and pastor details.", requestId: "" });
      return;
    }
    if (
      !normalizedServiceSchedule.length ||
      normalizedServiceSchedule.some(
        (row) =>
          !row.serviceName ||
          !Number.isInteger(row.dayOfWeek) ||
          row.dayOfWeek < 0 ||
          row.dayOfWeek > 6 ||
          !/^([01]\d|2[0-3]):[0-5]\d$/.test(row.startTime)
      )
    ) {
      setStatus({ type: "error", message: "Add a valid name, day, and time for every weekly service.", requestId: "" });
      return;
    }
    if (!normalizedJoinCode) {
      setStatus({ type: "error", message: "Generated join code is required.", requestId: "" });
      return;
    }
    if (!normalizedChurchSizeCategory) {
      setStatus({ type: "error", message: "Choose the church size category, including children.", requestId: "" });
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
    if (
      activatePayments &&
      (!normalizedSettlementBankName || !normalizedSettlementAccountName || !normalizedSettlementAccountNumber)
    ) {
      setStatus({
        type: "error",
        message: "Bank name, account holder, and account number are required for direct settlement setup.",
        requestId: "",
      });
      return;
    }
    if (activatePayments && settlementBanks.length > 0 && !normalizedSettlementBranchCode) {
      setStatus({
        type: "error",
        message: "Choose the settlement bank from the list so Churpay can verify the account.",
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
    if (!(representativeIdDocument instanceof File) || !representativeIdDocument.size) {
      setStatus({ type: "error", message: "Upload the primary representative ID document.", requestId: "" });
      return;
    }
    if (!(proofOfAddressDocument instanceof File) || !proofOfAddressDocument.size) {
      setStatus({ type: "error", message: "Upload proof of address for the church or primary representative.", requestId: "" });
      return;
    }
    if (!confirmRepresentativeAuthority) {
      setStatus({
        type: "error",
        message: "Confirm the representative is listed on the registration documents or authorized by a church resolution.",
        requestId: "",
      });
      return;
    }
    if (
      normalizedRepresentativeAuthorityType === "authorized_by_resolution" &&
      (!(representativeAuthorizationDocument instanceof File) || !representativeAuthorizationDocument.size)
    ) {
      setStatus({
        type: "error",
        message: "Upload the representative authorization letter or church resolution.",
        requestId: "",
      });
      return;
    }
    if (activatePayments && (!(bankProofDocument instanceof File) || !bankProofDocument.size)) {
      setStatus({
        type: "error",
        message: "Upload proof of bank account in the church name, not older than 3 months.",
        requestId: "",
      });
      return;
    }
    if (activatePayments && !confirmBankProofFreshness) {
      setStatus({
        type: "error",
        message: "Confirm the bank proof is in the church name and not older than 3 months.",
        requestId: "",
      });
      return;
    }

    setSubmitting(true);
    setStatus({ type: "", message: "", requestId: "" });
    setTrackedRequest(null);
    setTrackError("");

    try {
      const cipcPayload = await fileToPayload(cipcDocument, { label: "CIPC document" });
      const bankProofPayload =
        activatePayments && bankProofDocument instanceof File && bankProofDocument.size
          ? await fileToPayload(bankProofDocument, { label: "Proof of bank account" })
          : null;
      const churchLogoPayload =
        churchLogoDocument instanceof File && churchLogoDocument.size ? await fileToPayload(churchLogoDocument, { label: "Church logo" }) : null;
      const representativeIdPayload =
        await fileToPayload(representativeIdDocument, { label: "Primary representative ID" });
      const proofOfAddressPayload =
        await fileToPayload(proofOfAddressDocument, { label: "Proof of address" });
      const representativeAuthorizationPayload =
        normalizedRepresentativeAuthorityType === "authorized_by_resolution" &&
        representativeAuthorizationDocument instanceof File &&
        representativeAuthorizationDocument.size
          ? await fileToPayload(representativeAuthorizationDocument, { label: "Representative authorization letter" })
          : null;

      const payload = {
        churchName: normalizedChurchName,
        churchAddressLine1: normalizedChurchAddressLine1,
        churchAddressLine2: normalizedChurchAddressLine2,
        churchCity: normalizedChurchCity,
        churchProvince: normalizedChurchProvince,
        churchPostalCode: normalizedChurchPostalCode,
        churchCountry: normalizedChurchCountry,
        churchContactName: normalizedChurchContactName,
        churchContactPhone: normalizedChurchContactPhone,
        churchContactEmail: normalizedChurchContactEmail,
        pastorFullName: normalizedPastorFullName,
        pastorPhone: normalizedPastorPhone,
        pastorEmail: normalizedPastorEmail,
        serviceSchedule: normalizedServiceSchedule,
        requestedJoinCode: normalizedJoinCode,
        adminFullName: normalizedAdminFullName,
        adminPhone: normalizedAdminPhone,
        adminEmail: normalizedAdminEmail,
        adminEmailConfirm: normalizedAdminEmailConfirm,
        adminPassword,
        adminPasswordConfirm,
        churchSizeCategory: normalizedChurchSizeCategory,
        subscriptionPlanCode: normalizedSubscriptionPlanCode,
        acceptTerms: true,
        acceptCookies: true,
        activatePayments,
        paymentProvider: "paystack",
        paystackConnectRequested: activatePayments,
        settlementBankName: normalizedSettlementBankName,
        settlementAccountName: normalizedSettlementAccountName,
        settlementAccountNumber: normalizedSettlementAccountNumber,
        settlementBranchCode: normalizedSettlementBranchCode,
        settlementAccountType: normalizedSettlementAccountType,
        bankProofFreshnessConfirmed: activatePayments ? confirmBankProofFreshness : false,
        launchFunds,
        cipcDocument: cipcPayload,
        churchLogoDocument: churchLogoPayload,
        representativeIdDocument: representativeIdPayload,
        proofOfAddressDocument: proofOfAddressPayload,
        representativeAuthorityType: normalizedRepresentativeAuthorityType,
        representativeAuthorityConfirmed: true,
        representativeAuthorizationDocument: representativeAuthorizationPayload,
        bankProofDocument: bankProofPayload,
        bankConfirmationDocument: bankProofPayload,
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
      try {
        window.localStorage.removeItem(ONBOARDING_DRAFT_KEY);
      } catch {
        /* ignore storage errors */
      }
      setDraftNote("");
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
      setChurchSizeCategory("");
      setSubscriptionPlanCode("GROWTH_MONTHLY");
      setActivatePayments(true);
      setSettlementBankName("");
      setSettlementAccountName("");
      setSettlementAccountNumber("");
      setSettlementBranchCode("");
      setSettlementAccountType("Current");
      setLaunchFunds(["general", "tithe"]);
      setConfirmBankProofFreshness(false);
      setRepresentativeAuthorityType("listed_on_registration");
      setConfirmRepresentativeAuthority(false);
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

  async function loadTrackedRequest(requestId, { clearExisting = true } = {}) {
    if (!requestId) {
      setTrackError("Enter your onboarding request ID.");
      setTrackedRequest(null);
      return;
    }

    setTracking(true);
    setTrackError("");
    if (clearExisting) setTrackedRequest(null);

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

  async function onTrackStatus(event) {
    event.preventDefault();
    await loadTrackedRequest(trackId.trim());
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
    if (!requestId) return;

    setTrackId(requestId);
    setVerificationContext((prev) => ({
      requestId,
      email: email || prev.email || "",
      expiresAt: prev.expiresAt || "",
      provider: prev.provider || "",
    }));

    if (!token) {
      void loadTrackedRequest(requestId);
      return;
    }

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
  const trackedAdminEmailVerified = trackedRequest?.adminEmailVerified === true;
  const trackedRepresentativeAuthorityLabel =
    trackedRequest?.representativeAuthorityType === "listed_on_registration"
      ? "Listed on registration documents"
      : trackedRequest?.representativeAuthorityType === "authorized_by_resolution"
        ? "Authorized by church resolution"
        : "Missing";
  const selectedLaunchFundLabels = ONBOARDING_LAUNCH_FUNDS
    .filter((fund) => launchFunds.includes(fund.code))
    .map((fund) => fund.label);
  const selectedChurchSizeOption = CHURCH_SIZE_CATEGORY_OPTIONS.find((option) => option.code === churchSizeCategory) || null;
  const availableSubscriptionPlanOptions = ONBOARDING_GROWTH_PLAN_OPTIONS.filter(
    (plan) => churchSizeCategory && plan.sizeCategory === churchSizeCategory
  );
  function toggleLaunchFund(code) {
    const normalized = String(code || "").toLowerCase();
    if (normalized === "general" || normalized === "tithe") return;
    setLaunchFunds((current) => {
      const selected = new Set(current);
      if (selected.has(normalized)) selected.delete(normalized);
      else selected.add(normalized);
      selected.add("general");
      selected.add("tithe");
      return Array.from(selected);
    });
  }

  function updateServiceScheduleRow(index, patch) {
    setServiceSchedule((current) =>
      current.map((row, rowIndex) => (rowIndex === index ? { ...row, ...patch } : row))
    );
  }

  function addServiceScheduleRow() {
    setServiceSchedule((current) => [
      ...current,
      {
        serviceName: "Weekly service",
        dayOfWeek: 0,
        startTime: "11:00",
        durationMinutes: 120,
        timezone: "Africa/Johannesburg",
        active: true,
        autoCreate: true,
      },
    ]);
  }

  function removeServiceScheduleRow(index) {
    setServiceSchedule((current) => current.filter((_, rowIndex) => rowIndex !== index));
  }

  const ONBOARDING_WIZARD_STEPS = [
    { title: "Church", note: "Profile and join code" },
    { title: "You", note: "Pastor and admin access" },
    { title: "Church setup", note: "Address, services and settlement" },
    { title: "Verify", note: "Identity and bank proof" },
    { title: "Review", note: "Plan, consent, submit" },
  ];
  const req = <span className="vo-req"> *</span>;
  const goToOnboardingStep = (target) => {
    const next = Math.min(ONBOARDING_WIZARD_STEPS.length, Math.max(1, target));
    setStep(next);
    if (typeof window !== "undefined") {
      window.requestAnimationFrame(() => {
        const heading = document.querySelector(`.vo-step[data-step="${next}"] .vo-step-head h3`);
        if (heading) { heading.setAttribute("tabindex", "-1"); heading.focus({ preventScroll: true }); heading.scrollIntoView({ block: "start", behavior: window.matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth" }); }
      });
    }
  };
  const handleOnboardingNext = () => {
    const activeStep =
      typeof document !== "undefined" ? document.querySelector(".onboarding-form .vo-step.is-active") : null;
    if (activeStep) {
      const controls = activeStep.querySelectorAll("input, select, textarea");
      for (const control of controls) {
        if (!control.checkValidity()) {
          control.reportValidity();
          return;
        }
      }
    }
    goToOnboardingStep(step + 1);
  };
  const saveDraft = () => {
    const draft = {
      churchName,
      churchAddressLine1,
      churchAddressLine2,
      churchCity,
      churchProvince,
      churchPostalCode,
      churchCountry,
      churchContactName,
      churchContactPhone,
      churchContactEmail,
      pastorFullName,
      pastorPhone,
      pastorEmail,
      serviceSchedule,
      adminFullName,
      adminPhone,
      adminEmail,
      adminEmailConfirm,
      churchSizeCategory,
      subscriptionPlanCode,
      activatePayments,
      settlementBankName,
      settlementAccountName,
      settlementBranchCode,
      settlementAccountType,
      launchFunds,
      representativeAuthorityType,
    };
    try {
      window.localStorage.setItem(ONBOARDING_DRAFT_KEY, JSON.stringify(draft));
      setDraftNote("Draft saved on this device. Your password, documents, and bank account number aren't stored and will need re-entering.");
    } catch {
      setDraftNote("We couldn't save the draft on this device.");
    }
  };
  const clearDraft = () => {
    try {
      window.localStorage.removeItem(ONBOARDING_DRAFT_KEY);
    } catch {
      /* ignore storage errors */
    }
    setChurchName("");
    setChurchAddressLine1("");
    setChurchAddressLine2("");
    setChurchCity("");
    setChurchProvince("");
    setChurchPostalCode("");
    setChurchCountry("South Africa");
    setChurchContactName("");
    setChurchContactPhone("");
    setChurchContactEmail("");
    setPastorFullName("");
    setPastorPhone("");
    setPastorEmail("");
    setAdminFullName("");
    setAdminPhone("");
    setAdminEmail("");
    setAdminEmailConfirm("");
    setChurchSizeCategory("");
    setSettlementBankName("");
    setSettlementAccountName("");
    setSettlementAccountNumber("");
    setSettlementBranchCode("");
    setSettlementAccountType("Current");
    setRepresentativeAuthorityType("listed_on_registration");
    setStep(1);
    setDraftNote("Saved details cleared from this device.");
  };

  return (
    <div className={`vm-page vo-page${trackingOnly ? " vo-page--tracking" : ""}`}>
      <section className="vo-hero">
        <div className="vm-container">
          <div className="vo-hero-grid">
            <div className="vo-hero-copy">
              <span className="vo-kicker">{trackingOnly ? "Onboarding tracking" : "Church onboarding"}</span>
              <h1>{trackingOnly ? "Track your church onboarding." : "Set up your church."}</h1>
              <p className="vo-lead">
                {trackingOnly
                  ? "Verify the admin email, resend a fresh code, and see the latest review state for this onboarding request."
                  : "Start with your church name and size. Add your team and verification details in the following steps."}
              </p>
              <div className="vo-hero-pills">
                {trackingOnly ? (
                  <>
                    <span>{trackId || urlRequestId}</span>
                    <span>{trackedAdminEmailVerified ? "Email verified" : "Email verification pending"}</span>
                    <span>{trackedRequest?.verificationStatus || "Checking status"}</span>
                  </>
                ) : (
                  <>
                    <span>30-day Growth trial</span>
                    <span>Admin verification</span>
                    <span>Paystack-ready setup</span>
                  </>
                )}
              </div>
              <div className="vo-hero-metrics" aria-label="Onboarding highlights">
                <span><strong>01</strong> Church profile</span>
                <span><strong>02</strong> Admin access</span>
                <span><strong>03</strong> Payment review</span>
              </div>
            </div>
            <details className="vo-hero-note">
              <summary>What happens after submission?</summary>
              <ol>
                <li>Submit church and admin details.</li>
                <li>Verify the admin email code.</li>
                <li>Our team reviews the request and documents.</li>
                <li>Your admin portal is activated after approval.</li>
              </ol>
            </details>
          </div>
        </div>
      </section>

      <section className="vo-workspace">
        <div className="vm-container">
          <div className={`vo-frame${trackingOnly ? " vo-frame--tracking" : ""}`}>
            <div className={`vo-grid${trackingOnly ? " vo-grid--tracking" : ""}`}>
              {!trackingOnly ? (
              <form className="vo-panel vo-form-panel form onboarding-form" onSubmit={onSubmit} noValidate>
                <p className="vo-join-label">Step {step} of {ONBOARDING_WIZARD_STEPS.length}</p>

                <div className="vo-onboarding-steps" aria-label="Onboarding steps">
                  {ONBOARDING_WIZARD_STEPS.map((wizardStep, index) => {
                    const stepNumber = index + 1;
                    const stateClass =
                      step === stepNumber ? " is-active" : step > stepNumber ? " is-complete" : "";
                    return (
                      <div
                        key={wizardStep.title}
                        className={`vo-onboarding-step${stateClass}`}
                        aria-current={step === stepNumber ? "step" : undefined}
                      >
                        <span>{step > stepNumber ? "✓" : stepNumber}</span>
                        <strong>{wizardStep.title}</strong>
                        <small>{wizardStep.note}</small>
                      </div>
                    );
                  })}
                </div>

                <div className={`vo-step${step === 1 ? " is-active" : ""}`} data-step="1">
                <div className="vo-step-head">
                  <p className="vo-step-kicker">Step 1</p>
                  <h3>Tell us about your church</h3>
                  <p className="vo-step-desc">Just the basics — we'll create your join code automatically.</p>
                </div>
                <div className="vo-form-section">
                  <label className="vo-span-full">
                    Church name{req}
                    <input name="churchName" type="text" required value={churchName} onChange={(event) => setChurchName(event.target.value)} />
                  </label>
                  <input type="hidden" name="requestedJoinCode" value={requestedJoinCode} readOnly />
                  <p className={`vo-joincode${requestedJoinCode ? " is-ready" : ""}`}>
                    {requestedJoinCode ? (
                      <>Your join code will be <strong>{requestedJoinCode}</strong></>
                    ) : joinCodeLoading ? (
                      "Generating your join code…"
                    ) : (
                      "Your join code is generated automatically from the church name."
                    )}
                  </p>
                  {joinCodeError ? <p className="form-status error">{joinCodeError}</p> : null}
                  <div className="vo-form-grid vo-form-grid--2">
                    <label>
                      Country{req}
                      <input name="churchCountry" type="text" required value={churchCountry} onChange={(event) => setChurchCountry(event.target.value)} />
                    </label>
                    <label>
                      Church size{req}
                      <select name="churchSizeCategory" required value={churchSizeCategory} onChange={(event) => setChurchSizeCategory(event.target.value)}>
                        <option value="">Select size</option>
                        {CHURCH_SIZE_CATEGORY_OPTIONS.map((option) => (
                          <option key={option.code} value={option.code}>{option.label} — {option.plan} ({option.price})</option>
                        ))}
                      </select>
                    </label>
                  </div>
                  {selectedChurchSizeOption ? (
                    <p className="form-hint">
                      Selected: {selectedChurchSizeOption.plan} ({selectedChurchSizeOption.price}) with {selectedChurchSizeOption.fee} Churpay platform fee.
                    </p>
                  ) : null}
                  <p className="vo-secure-line">Identity and bank-proof review before Paystack settlement is switched on.</p>
                </div>

                <div className="vo-step-foot">
                  <span className="vo-step-spacer" />
                  <div className="vo-foot-actions">
                    <button type="button" className="btn btn-ghost vo-save-btn" onClick={saveDraft}>Save &amp; finish later</button>
                    <button type="button" className="btn btn-primary" onClick={handleOnboardingNext}>Continue</button>
                  </div>
                </div>
                </div>

                <div className={`vo-step${step === 2 ? " is-active" : ""}`} data-step="2">
                <div className="vo-step-head">
                  <p className="vo-step-kicker">Step 2</p>
                  <h3>Your details</h3>
                  <p className="vo-step-desc">The people who lead and manage the church.</p>
                </div>
                <div className="vo-form-section"><h3>Church contact</h3>
                  <div className="vo-form-grid vo-form-grid--2">
                    <label>
                      Church contact person{req}
                      <input name="churchContactName" type="text" required value={churchContactName} onChange={(event) => setChurchContactName(event.target.value)} />
                    </label>
                    <label>
                      Church contact phone{req}
                      <input name="churchContactPhone" type="text" required value={churchContactPhone} onChange={(event) => setChurchContactPhone(event.target.value)} />
                    </label>
                    <label className="vo-span-full">
                      Church contact email{req}
                      <input name="churchContactEmail" type="email" required value={churchContactEmail} onChange={(event) => setChurchContactEmail(event.target.value)} />
                    </label>
                  </div>
                </div>
                <div className="vo-form-section">
                  <div className="vo-section-head">
                    <h3>Pastor details</h3>
                    <p>Share the senior pastor or accountable ministry leader who can confirm the church application.</p>
                  </div>
                  <div className="vo-form-grid vo-form-grid--2">
                    <label>
                      Pastor full name{req}
                      <input name="pastorFullName" type="text" required value={pastorFullName} onChange={(event) => setPastorFullName(event.target.value)} />
                    </label>
                    <label>
                      Pastor phone{req}
                      <input name="pastorPhone" type="text" required value={pastorPhone} onChange={(event) => setPastorPhone(event.target.value)} />
                    </label>
                    <label className="vo-span-full">
                      Pastor email{req}
                      <input name="pastorEmail" type="email" required value={pastorEmail} onChange={(event) => setPastorEmail(event.target.value)} />
                    </label>
                  </div>
                </div>

                <div className="vo-form-section">
                  <div className="vo-section-head">
                    <h3>Admin access</h3>
                    <p>Create the church admin identity that will own the portal after approval.</p>
                  </div>
                  <div className="vo-form-grid vo-form-grid--2">
                    <label>
                      Admin full name{req}
                      <input name="adminFullName" type="text" required value={adminFullName} onChange={(event) => setAdminFullName(event.target.value)} />
                    </label>
                    <label>
                      Admin phone number{req}
                      <input name="adminPhone" type="text" required value={adminPhone} onChange={(event) => setAdminPhone(event.target.value)} />
                    </label>
                    <label>
                      Admin email{req}
                      <input name="adminEmail" type="email" required value={adminEmail} onChange={(event) => setAdminEmail(event.target.value)} />
                    </label>
                    <label>
                      Confirm admin email{req}
                      <input
                        name="adminEmailConfirm"
                        type="email"
                        required
                        value={adminEmailConfirm}
                        onChange={(event) => setAdminEmailConfirm(event.target.value)}
                      />
                    </label>
                    <label>
                      Admin password{req}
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
                      Confirm admin password{req}
                      <input
                        name="adminPasswordConfirm"
                        type="password"
                        minLength={8}
                        required
                        value={adminPasswordConfirm}
                        onChange={(event) => setAdminPasswordConfirm(event.target.value)}
                      />
                    </label>
                  </div>
                </div>

                <div className="vo-step-foot">
                  <button type="button" className="btn btn-ghost" onClick={() => goToOnboardingStep(step - 1)}>Back</button>
                  <div className="vo-foot-actions">
                    <button type="button" className="btn btn-ghost vo-save-btn" onClick={saveDraft}>Save &amp; finish later</button>
                    <button type="button" className="btn btn-primary" onClick={handleOnboardingNext}>Continue</button>
                  </div>
                </div>
                </div>

                <div className={`vo-step${step === 3 ? " is-active" : ""}`} data-step="3">
                <div className="vo-step-head">
                  <p className="vo-step-kicker">Step 3</p>
                  <h3>Church settlement account</h3>
                  <p className="vo-step-desc">Where Paystack will settle offerings: the church’s verified bank account. Paystack settles T+2 ZAR. ChurPay never holds these funds.</p>
                </div>
                <div className="vo-form-section"><h3>Church address</h3>
                  <label className="vo-span-full">
                    Street address{req}
                    <input name="churchAddressLine1" type="text" required value={churchAddressLine1} onChange={(event) => setChurchAddressLine1(event.target.value)} placeholder="123 Main Road" />
                  </label>
                  <label className="vo-span-full">
                    Address line 2
                    <input name="churchAddressLine2" type="text" value={churchAddressLine2} onChange={(event) => setChurchAddressLine2(event.target.value)} placeholder="Optional unit, suburb, or extra detail" />
                  </label>
                  <div className="vo-form-grid vo-form-grid--3">
                    <label>
                      City{req}
                      <input name="churchCity" type="text" required value={churchCity} onChange={(event) => setChurchCity(event.target.value)} placeholder="Johannesburg" />
                    </label>
                    <label>
                      Province{req}
                      <select name="churchProvince" required value={churchProvince} onChange={(event) => setChurchProvince(event.target.value)}>
                        <option value="">Select province</option>
                        {["Eastern Cape", "Free State", "Gauteng", "KwaZulu-Natal", "Limpopo", "Mpumalanga", "Northern Cape", "North West", "Western Cape"].map((province) => (
                          <option key={province} value={province}>{province}</option>
                        ))}
                      </select>
                    </label>
                    <label>
                      Postal code
                      <input name="churchPostalCode" type="text" value={churchPostalCode} onChange={(event) => setChurchPostalCode(event.target.value)} placeholder="2000" />
                    </label>
                  </div>
                </div>
                <div className="vo-form-section">
                  <div className="vo-form-grid vo-form-grid--2">
                    {settlementBanks.length ? (
                      <label>
                        Bank{req}
                        <select
                          required
                          value={settlementBranchCode}
                          onChange={(event) => {
                            const option = event.target.selectedOptions?.[0];
                            setSettlementBranchCode(event.target.value);
                            setSettlementBankName(option?.dataset?.bankName || "");
                          }}
                        >
                          <option value="">Select bank</option>
                          {settlementBanks.map((bank) => (
                            <option key={`${bank.code}-${bank.name}`} value={bank.code} data-bank-name={bank.name}>
                              {bank.name}
                            </option>
                          ))}
                        </select>
                      </label>
                    ) : (
                      <label>
                        Bank{req}
                        <input
                          type="text"
                          required
                          value={settlementBankName}
                          onChange={(event) => setSettlementBankName(event.target.value)}
                          placeholder={settlementBanksLoading ? "Loading banks..." : "e.g. FNB, Standard Bank, Capitec"}
                        />
                      </label>
                    )}
                    <label>
                      Account type
                      <select value={settlementAccountType} onChange={(event) => setSettlementAccountType(event.target.value)}>
                        <option value="Current">Current</option>
                        <option value="Savings">Savings</option>
                        <option value="Transmission">Transmission</option>
                        <option value="Business">Business</option>
                      </select>
                    </label>
                    <label className="vo-span-full">
                      Account holder name{req}
                      <input
                        type="text"
                        required
                        value={settlementAccountName}
                        onChange={(event) => setSettlementAccountName(event.target.value)}
                        placeholder="As it appears on the bank account"
                      />
                    </label>
                    <label>
                      Account number{req}
                      <input
                        type="text"
                        inputMode="numeric"
                        required
                        value={settlementAccountNumber}
                        onChange={(event) => setSettlementAccountNumber(event.target.value)}
                        placeholder="000 000 0000"
                      />
                    </label>
                    <label>
                      Branch code{req}
                      <input
                        type="text"
                        inputMode="numeric"
                        value={settlementBranchCode}
                        onChange={(event) => setSettlementBranchCode(event.target.value)}
                        placeholder={settlementBanks.length ? "Auto-filled from bank" : "250655"}
                        readOnly={settlementBanks.length > 0}
                      />
                    </label>
                    {settlementBanksError ? (
                      <p className="form-hint vo-span-full">{settlementBanksError} You can still submit; Churpay will verify the account before approval.</p>
                    ) : null}
                  </div>
                  <p className="form-hint">Churpay remains non-custodial. The church settlement account is reviewed before the church is approved.</p>
                </div>

                <div className="vo-form-section">
                  <div className="vo-section-head">
                    <h3>First giving funds</h3>
                    <p>General Offering and Tithe are created automatically. Add any launch funds the church wants ready on day one.</p>
                  </div>
                  <div className="vo-fund-picker" aria-label="Launch giving funds">
                    {ONBOARDING_LAUNCH_FUNDS.map((fund) => {
                      const selected = launchFunds.includes(fund.code);
                      return (
                        <label key={fund.code} className={`vo-fund-pill${selected ? " is-selected" : ""}${fund.required ? " is-required" : ""}`}>
                          <input
                            type="checkbox"
                            checked={selected}
                            disabled={fund.required}
                            onChange={() => toggleLaunchFund(fund.code)}
                          />
                          <span>{fund.label}</span>
                          {fund.required ? <small>Required</small> : null}
                        </label>
                      );
                    })}
                  </div>
                  <p className="form-hint">Selected: {selectedLaunchFundLabels.join(", ")}</p>
                </div>

                  <div className="vo-service-schedule vo-span-full">
                    <div className="vo-section-head">
                      <h3>Weekly service times</h3>
                      <p>Churpay uses these times to create services and send check-in reminders for your church.</p>
                    </div>
                    <div className="vo-service-schedule-list">
                      {serviceSchedule.map((service, index) => (
                        <div className="vo-service-schedule-row" key={`${index}-${service.dayOfWeek}-${service.startTime}`}>
                          <label className="vo-service-name">
                            Service name{req}
                            <input
                              type="text"
                              required
                              maxLength={120}
                              value={service.serviceName}
                              onChange={(event) => updateServiceScheduleRow(index, { serviceName: event.target.value })}
                              placeholder="Sunday Main Service"
                            />
                          </label>
                          <label>
                            Day{req}
                            <select
                              required
                              value={service.dayOfWeek}
                              onChange={(event) => updateServiceScheduleRow(index, { dayOfWeek: Number(event.target.value) })}
                            >
                              {CHURCH_SERVICE_DAYS.map((day, dayIndex) => (
                                <option key={day} value={dayIndex}>{day}</option>
                              ))}
                            </select>
                          </label>
                          <label>
                            Starts{req}
                            <input
                              type="time"
                              required
                              value={service.startTime}
                              onChange={(event) => updateServiceScheduleRow(index, { startTime: event.target.value })}
                            />
                          </label>
                          <label>
                            Duration
                            <select
                              value={service.durationMinutes}
                              onChange={(event) => updateServiceScheduleRow(index, { durationMinutes: Number(event.target.value) })}
                            >
                              <option value={60}>1 hour</option>
                              <option value={90}>1½ hours</option>
                              <option value={120}>2 hours</option>
                              <option value={150}>2½ hours</option>
                              <option value={180}>3 hours</option>
                            </select>
                          </label>
                          <button
                            type="button"
                            className="btn btn-ghost vo-service-remove"
                            onClick={() => removeServiceScheduleRow(index)}
                            disabled={serviceSchedule.length === 1}
                            aria-label={`Remove ${service.serviceName || "service"}`}
                          >
                            Remove
                          </button>
                        </div>
                      ))}
                    </div>
                    <button type="button" className="btn btn-ghost vo-service-add" onClick={addServiceScheduleRow}>
                      Add another service
                    </button>
                    <p className="form-hint">Times use South African time (Africa/Johannesburg). You can change them later in Admin → Setup.</p>
                  </div>
                <div className="vo-step-foot">
                  <button type="button" className="btn btn-ghost" onClick={() => goToOnboardingStep(step - 1)}>Back</button>
                  <div className="vo-foot-actions">
                    <button type="button" className="btn btn-ghost vo-save-btn" onClick={saveDraft}>Save &amp; finish later</button>
                    <button type="button" className="btn btn-primary" onClick={handleOnboardingNext}>Continue</button>
                  </div>
                </div>
                </div>

                <div className={`vo-step${step === 4 ? " is-active" : ""}`} data-step="4">
                <div className="vo-step-head">
                  <p className="vo-step-kicker">Step 4</p>
                  <h3>Verify your church</h3>
                  <p className="vo-step-desc">Paystack merchant onboarding and our review require church identity and a recent bank proof in the church’s name. This is merchant KYC, not a ChurPay FIC registration. Upload now or save and finish later.</p>
                </div>
                  <label className="vo-upload vo-upload--compact">
                    <span>Church logo for app, admin portal, and website display</span>
                    <input name="churchLogoDocument" type="file" accept="image/jpeg,image/png,image/webp" />
                    <small>Optional. Upload a square PNG, JPG, or WEBP now, or add your logo after activation.</small>
                  </label>
                <div className="vo-form-section">
                  <div className="vo-doc-grid">
                    <label className="vo-upload">
                      <span>CIPC document (PDF/JPG/PNG/WEBP)</span>
                      <input name="cipcDocument" type="file" accept=".pdf,image/jpeg,image/png,image/webp" required />
                    </label>
                    <label className="vo-upload">
                      <span>Proof of bank account in church name (not older than 3 months)</span>
                      <input
                        name="bankProofDocument"
                        type="file"
                        accept=".pdf,image/jpeg,image/png,image/webp"
                        required={activatePayments}
                      />
                      <small>
                        Bank confirmation letter or stamped statement showing the church account name, dated within the last 3 months.
                      </small>
                    </label>
                    <label className="vo-upload">
                      <span>Primary representative ID document (PDF/JPG/PNG/WEBP)</span>
                      <input name="representativeIdDocument" type="file" accept=".pdf,image/jpeg,image/png,image/webp" required />
                      <small>ID document for the person accountable for this onboarding.</small>
                    </label>
                    <label className="vo-upload">
                      <span>Proof of address (PDF/JPG/PNG/WEBP)</span>
                      <input name="proofOfAddressDocument" type="file" accept=".pdf,image/jpeg,image/png,image/webp" required />
                      <small>Recent proof for the church address or the primary representative.</small>
                    </label>
                  </div>

                  <p className="form-hint vo-subhead"><strong>Your authority to act for the church</strong></p>
                  <div className="onboarding-plan-grid vo-plan-grid" aria-label="Representative authority">
                    <label className={`onboarding-plan-option vo-plan-option${representativeAuthorityType === "listed_on_registration" ? " active" : ""}`}>
                      <input
                        type="radio"
                        name="representativeAuthorityType"
                        value="listed_on_registration"
                        checked={representativeAuthorityType === "listed_on_registration"}
                        onChange={() => setRepresentativeAuthorityType("listed_on_registration")}
                      />
                      <span className="onboarding-plan-title">Listed on registration documents</span>
                      <span className="onboarding-plan-note">The representative appears on the church registration, CIPC, or NPO papers.</span>
                    </label>
                    <label className={`onboarding-plan-option vo-plan-option${representativeAuthorityType === "authorized_by_resolution" ? " active" : ""}`}>
                      <input
                        type="radio"
                        name="representativeAuthorityType"
                        value="authorized_by_resolution"
                        checked={representativeAuthorityType === "authorized_by_resolution"}
                        onChange={() => setRepresentativeAuthorityType("authorized_by_resolution")}
                      />
                      <span className="onboarding-plan-title">Authorized by church resolution</span>
                      <span className="onboarding-plan-note">Use this if the accountable person is not listed on the official papers.</span>
                    </label>
                  </div>
                  {representativeAuthorityType === "authorized_by_resolution" ? (
                    <label className="vo-upload">
                      <span>Authorization letter or church resolution (PDF/JPG/PNG/WEBP)</span>
                      <input
                        name="representativeAuthorizationDocument"
                        type="file"
                        accept=".pdf,image/jpeg,image/png,image/webp"
                        required
                      />
                      <small>Required if the representative is not listed on the church registration documents.</small>
                    </label>
                  ) : null}

                  <div className="vo-check-stack">
                    {activatePayments ? (
                      <label className="terms-check">
                        <input
                          type="checkbox"
                          checked={confirmBankProofFreshness}
                          onChange={(event) => setConfirmBankProofFreshness(!!event.target.checked)}
                          required
                        />
                        <span>I confirm the bank proof is in the church name and is not older than 3 months.</span>
                      </label>
                    ) : null}
                    <label className="terms-check">
                      <input
                        type="checkbox"
                        checked={confirmRepresentativeAuthority}
                        onChange={(event) => setConfirmRepresentativeAuthority(!!event.target.checked)}
                        required
                      />
                      <span>
                        I confirm the representative is listed on official registration documents or authorized by a signed church resolution.
                      </span>
                    </label>
                  </div>

                  <div className="inline-callout notice vo-callout">
                    <h4>Settlement review</h4>
                    <p className="form-hint">
                      The church bank account and recent proof document are checked by the Churpay team before payments are
                      switched on.
                    </p>
                  </div>
                </div>

                <div className="vo-step-foot">
                  <button type="button" className="btn btn-ghost" onClick={() => goToOnboardingStep(step - 1)}>Back</button>
                  <div className="vo-foot-actions">
                    <button type="button" className="btn btn-ghost vo-save-btn" onClick={saveDraft}>Save &amp; finish later</button>
                    <button type="button" className="btn btn-primary" onClick={handleOnboardingNext}>Continue</button>
                  </div>
                </div>
                </div>

                <div className={`vo-step${step === 5 ? " is-active" : ""}`} data-step="5">
                <div className="vo-step-head">
                  <p className="vo-step-kicker">Step 5</p>
                  <h3>Review and submit</h3>
                  <p className="vo-step-desc">Choose your plan, confirm consent, and send your application.</p>
                </div>
                <div className="vo-form-section">
                  <div className="vo-section-head">
                    <h3>Trial and billing</h3>
                    <p>
                      Starter stays free. Growth and Church+ include a 30-day trial before monthly or annual billing starts.
                    </p>
                  </div>
                  <div className="onboarding-plan-grid vo-plan-grid">
                    {availableSubscriptionPlanOptions.map((plan) => {
                      const checked = subscriptionPlanCode === plan.code;
                      return (
                        <label key={plan.code} className={`onboarding-plan-option vo-plan-option${checked ? " active" : ""}`}>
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
                  {!availableSubscriptionPlanOptions.length ? (
                    <p className="form-hint">Choose a church size above to see the correct trial and billing option.</p>
                  ) : null}
                </div>

                <div className="vo-form-section">
                  <div className="vo-section-head">
                    <h3>Consent and submit</h3>
                    <p>These confirmations are required before the request can move into review.</p>
                  </div>
                  <div className="vo-check-stack">
                    <label className="terms-check">
                      <input
                        type="checkbox"
                        checked={acceptTerms}
                        onChange={(event) => setAcceptTerms(!!event.target.checked)}
                        required
                      />
                      <span>
                        I agree to the <a href="/legal/terms" target="_blank" rel="noreferrer">Terms and Conditions</a>.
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
                        I agree to cookie consent and the <a href="/legal/privacy" target="_blank" rel="noreferrer">Privacy Policy</a>.
                      </span>
                    </label>
                  </div>
                  <p className="form-hint">
                    All onboarding requests are reviewed as <strong>pending</strong> before approval. Your admin login is activated only
                    after approval and verified email confirmation.
                  </p>

                  <div className="vo-submit-row">
                    <button type="button" className="btn btn-ghost" onClick={() => goToOnboardingStep(step - 1)}>Back</button>
                    <button type="button" className="btn btn-ghost vo-save-btn" onClick={saveDraft}>Save &amp; finish later</button>
                    <button type="submit" className="btn btn-primary" disabled={submitting || joinCodeLoading}>
                      {submitting ? "Submitting..." : "Submit onboarding"}
                    </button>
                    {status.requestId ? (
                      <p className="vo-request-id">
                        Request ID <code>{status.requestId}</code>
                      </p>
                    ) : null}
                  </div>
                  {status.message ? <p className={`form-status ${status.type}`}>{status.message}</p> : null}
                </div>
                </div>
                {draftNote ? (
                  <div className="vo-draft-banner-row">
                    <p className="form-status success vo-draft-banner">{draftNote}</p>
                    <button type="button" className="btn btn-ghost vo-clear-btn" onClick={clearDraft}>Clear saved details</button>
                  </div>
                ) : null}
                <p className="vo-draft-help">Save &amp; finish later keeps a draft on this device only. Passwords, documents and bank account numbers need re-entry.</p>
              </form>
              ) : null}

              <aside className={`vo-side-stack${trackingOnly ? " vo-tracking-stack" : ""}`}>
                <article className="vo-panel">
                  <div className="vo-panel-head">
                    <span className="vo-panel-kicker">{trackingOnly ? "Track request" : "Track"}</span>
                    <h2>Verification status</h2>
                    <p>
                      {trackingOnly
                        ? "This page is only for the selected onboarding request."
                        : "Enter the onboarding request ID to continue verification or check the latest review state."}
                    </p>
                  </div>
                  {trackingOnly ? (
                    <div className="vo-track-request-strip">
                      <span>Request ID</span>
                      <code>{trackId || urlRequestId}</code>
                      <button
                        type="button"
                        className="btn btn-ghost"
                        disabled={tracking}
                        onClick={() => loadTrackedRequest((trackId || urlRequestId).trim(), { clearExisting: false })}
                      >
                        {tracking ? "Refreshing..." : "Refresh status"}
                      </button>
                    </div>
                  ) : (
                    <form className="form vo-status-form" onSubmit={onTrackStatus}>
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
                  )}
                  {trackError ? <p className="form-status error">{trackError}</p> : null}
                  {trackingOnly && tracking && !trackedRequest ? <p className="form-hint">Loading request status...</p> : null}

                  {verificationContext.requestId && !trackedAdminEmailVerified ? (
                    <div className="verification-box vo-verification-box">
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
                  {verificationContext.requestId && trackedAdminEmailVerified ? (
                    <p className="form-status success">
                      Admin email verified. Your onboarding can now be reviewed by Churpay.
                    </p>
                  ) : null}

                  {trackedRequest ? (
                    <div className="status-block vo-status-block">
                      <p className={`status-badge ${verificationStatus || "pending"}`}>{trackedRequest.verificationStatus}</p>
                      <div className="status-list">
                        <p><strong>Church:</strong> {trackedRequest.churchName}</p>
                        <p><strong>Admin:</strong> {trackedRequest.adminFullName}</p>
                        <p>
                          <strong>Church size:</strong>{" "}
                          {trackedRequest.churchSizeCategoryLabel ||
                            CHURCH_SIZE_CATEGORY_OPTIONS.find((option) => option.code === trackedRequest.churchSizeCategory)?.label ||
                            "Not captured"}
                        </p>
                        <p>
                          <strong>Trial / billing:</strong>{" "}
                          {trackedRequest.subscriptionPlanLabel ||
                            ONBOARDING_GROWTH_PLAN_OPTIONS.find((plan) => plan.code === trackedRequest.subscriptionPlanCode)?.price ||
                            "Growth Monthly (R499/month)"}
                        </p>
                        <p>
                          <strong>Admin email verified:</strong>{" "}
                          {trackedAdminEmailVerified ? "Yes - ready for review" : "Pending - verify before approval"}
                        </p>
                        <p>
                          <strong>Direct settlement:</strong>{" "}
                          {trackedRequest.paystackConnectRequested || trackedRequest.bankAccountLast4
                            ? `Requested${trackedRequest.bankAccountLast4 ? ` (account ending ${trackedRequest.bankAccountLast4})` : ""}`
                            : "Not requested"}
                        </p>
                        {trackedRequest.primaryBankName ? <p><strong>Settlement bank:</strong> {trackedRequest.primaryBankName}</p> : null}
                        <p><strong>CIPC document:</strong> {trackedRequest.cipcFilename || "Missing"}</p>
                        <p><strong>Representative ID:</strong> {trackedRequest.representativeIdFilename || "Missing"}</p>
                        <p><strong>Proof of address:</strong> {trackedRequest.proofOfAddressFilename || "Missing"}</p>
                        <p><strong>Representative authority:</strong> {trackedRepresentativeAuthorityLabel}</p>
                        {trackedRequest.representativeAuthorizationFilename ? (
                          <p><strong>Authorization letter:</strong> {trackedRequest.representativeAuthorizationFilename}</p>
                        ) : null}
                        <p><strong>Church logo:</strong> {trackedRequest.churchLogoFilename || "Not uploaded"}</p>
                        <p><strong>Bank proof:</strong> {trackedRequest.bankConfirmationFilename || "Missing"}</p>
                        <p>
                          <strong>Bank proof freshness:</strong>{" "}
                          {trackedRequest.bankProofFreshnessConfirmedAt
                            ? `Confirmed ${new Date(trackedRequest.bankProofFreshnessConfirmedAt).toLocaleString()}`
                            : "Not confirmed"}
                        </p>
                        <p>
                          <strong>Launch funds:</strong>{" "}
                          {Array.isArray(trackedRequest.launchFunds) && trackedRequest.launchFunds.length
                            ? trackedRequest.launchFunds.join(", ")
                            : "General Offering, Tithe"}
                        </p>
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

                  <p className="form-hint">
                    Need assistance? Use <a href={WHATSAPP_LINK} target="_blank" rel="noreferrer">WhatsApp support ({WHATSAPP_NUMBER_DISPLAY})</a>.
                  </p>
                </article>

                <article className="vo-panel vo-support-panel">
                  <div className="vo-panel-head">
                    <span className="vo-panel-kicker">{trackingOnly ? "Next" : "Review"}</span>
                    <h2>{trackingOnly ? "What happens from here" : "Before you submit"}</h2>
                  </div>
                  {trackingOnly ? (
                    <ul className="vo-checklist">
                      <li>Verify the admin email if it is still pending.</li>
                      <li>Use Resend code if the previous email code expired.</li>
                      <li>Churpay reviews the church details, representative documents, and bank proof.</li>
                      <li>The admin portal is activated after approval.</li>
                    </ul>
                  ) : (
                    <ul className="vo-checklist">
                      <li>Church name and generated join code are correct.</li>
                      <li>Logo is uploaded if the church wants branding visible from day one.</li>
                      <li>Admin email and password are final.</li>
                      <li>First giving funds are selected for launch.</li>
                      <li>CIPC document is attached and readable.</li>
                      <li>Representative ID and proof of address are attached and readable.</li>
                      <li>Representative is listed on official documents, or authorization letter/resolution is attached.</li>
                      <li>Proof of bank account is in the church name and dated within 3 months.</li>
                      <li>Direct settlement bank details are added if activation is requested.</li>
                      <li>Terms and privacy consent are checked.</li>
                    </ul>
                  )}
                </article>
              </aside>
            </div>
          </div>
        </div>
      </section>

    </div>
  );
}

function JobsPage({
  scope = "church",
  eyebrow = "Church hiring",
  title = "Church Jobs",
  lead = "Open ministry, staff, volunteer, and contract opportunities from churches using Churpay.",
  emptyTitle = "No open roles right now",
  emptyBody = "Check again later for roles posted by churches using Churpay.",
} = {}) {
  const [jobs, setJobs] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [meta, setMeta] = useState({ count: 0, returned: 0 });
  const [searchDraft, setSearchDraft] = useState("");
  const [search, setSearch] = useState("");
  const [employmentType, setEmploymentType] = useState("");
  const [shareJobRecord, setShareJobRecord] = useState(null);

  useEffect(() => {
    let alive = true;
    setLoading(true);
    setError("");

    const params = new URLSearchParams();
    params.set("limit", "30");
    if (scope) params.set("scope", scope);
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
  }, [scope, search, employmentType]);

  function onApplyFilter(event) {
    event.preventDefault();
    setSearch(searchDraft.trim());
  }

  return (
    <VesselContentPage
      eyebrow={eyebrow}
      title={title}
      lead={lead}
      className="jobs-page"
    >
      <form className="card form jobs-filter-form" onSubmit={onApplyFilter}>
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
          <h3>{emptyTitle}</h3>
          <p>{emptyBody}</p>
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
                {job.applicationUrl ? (
                  <a href={job.applicationUrl} className="btn btn-primary" target="_blank" rel="noreferrer">Apply</a>
                ) : job.applicationEmail ? (
                  <a href={`mailto:${job.applicationEmail}`} className="btn btn-primary">Apply by email</a>
                ) : (
                  <Link to={`/jobs/${encodeURIComponent(job.slug)}#apply`} className="btn btn-primary">Apply</Link>
                )}
                <Link to={`/jobs/${encodeURIComponent(job.slug)}`} className="btn btn-ghost">View role</Link>
                <button type="button" className="btn btn-ghost" onClick={() => setShareJobRecord(job)}>Share</button>
              </div>
            </article>
          ))}
        </div>
      ) : null}
      {shareJobRecord ? <JobShareModal job={shareJobRecord} onClose={() => setShareJobRecord(null)} /> : null}
    </VesselContentPage>
  );
}

function JobDetailPage() {
  const { slug = "" } = useParams();
  const [job, setJob] = useState(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [applyStatus, setApplyStatus] = useState({ type: "", message: "" });
  const [applying, setApplying] = useState(false);
  const [shareOpen, setShareOpen] = useState(false);

  useEffect(() => {
    let alive = true;
    setLoading(true);
    setError("");
    setJob(null);
    setApplyStatus({ type: "", message: "" });
    setShareOpen(false);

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
      <VesselContentPage eyebrow="Church hiring" title="Job details" lead="Loading job details..." />
    );
  }

  if (error || !job) {
    return (
      <VesselContentPage
        eyebrow="Church hiring"
        title="Job not found"
        lead={error || "The role may have closed or moved."}
        actions={<Link to="/jobs" className="btn btn-primary">Back to jobs</Link>}
      />
    );
  }

  return (
    <VesselContentPage
      eyebrow="Church hiring"
      title={job.title}
      lead={`${job.churchName || "Churpay"}${job.location ? ` • ${job.location}` : ""}`}
      className="job-detail-page"
      actions={<Link to="/jobs" className="btn btn-ghost">Back to jobs</Link>}
    >
      <article className="card job-detail-card">
        <p className="job-chip">{formatEmploymentType(job.employmentType)}</p>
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
          <button type="button" className="btn btn-ghost" onClick={() => setShareOpen(true)}>Share</button>
        </div>
      </article>

      <article className="card job-apply-card" id="apply">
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
      {shareOpen ? <JobShareModal job={job} onClose={() => setShareOpen(false)} /> : null}
    </VesselContentPage>
  );
}

function AboutPage() {
  return (
    <VesselContentPage
      eyebrow="Company"
      title="Churpay helps churches receive giving, serve members, and run cleaner operations."
      lead="Built for South African churches, Churpay connects the member app, QR giving, church finance, attendance, communication, and admin records in one trusted workspace."
      actions={(
        <>
          <a href={ANDROID_APP_LINK} className="btn btn-primary" target="_blank" rel="noreferrer">Get the Android app</a>
          <Link to="/onboarding" className="btn btn-ghost">Onboard your church</Link>
        </>
      )}
      className="about-page"
    >
      <section className="about-story">
        <div className="about-story-copy">
          <p className="about-kicker">What Churpay does</p>
          <h2>Members give in seconds. Churches keep the record.</h2>
          <p>
            A church creates funds like Tithe, General Offering, Building Fund, projects, or events. Members give from the app
            or by scanning a QR code, receive receipts, and the church sees every transaction with the fund, giver, status,
            method, and Paystack settlement status.
          </p>
        </div>
        <figure className="about-image-panel">
          <picture>
            <source srcSet="/assets/marketing/churpay-hero-member.webp?v=20260529webp1" type="image/webp" />
            <img src="/assets/marketing/churpay-hero-member.jpg?v=20260509web1" alt="A member using Churpay on a phone" />
          </picture>
          <figcaption>Made for Sunday giving, weekly admin, and month-end reporting.</figcaption>
        </figure>
      </section>

      <section className="about-pillar-grid" aria-label="Who Churpay serves">
        <article className="card">
          <p className="about-kicker">For members</p>
          <h3>Simple giving</h3>
          <p>Give to the right fund, keep receipts, view giving history, and use church QR links without asking the finance team for banking details.</p>
        </article>
        <article className="card">
          <p className="about-kicker">For leaders</p>
          <h3>One church workspace</h3>
          <p>Manage funds, members, check-ins, projects, jobs, events, communications, expenses, budgets, and staff tools from the admin portal.</p>
        </article>
        <article className="card">
          <p className="about-kicker">For finance teams</p>
          <h3>Clear records</h3>
          <p>Track income by fund, review payment status, reconcile cash and online giving, export reports, and follow settlement activity with less spreadsheet work.</p>
        </article>
      </section>

      <section className="about-flow">
        <div>
          <p className="about-kicker">How it works</p>
          <h2>From QR code to clean report.</h2>
        </div>
        <ol>
          <li>
            <strong>Church joins</strong>
            <span>We verify church details, admins, documents, and settlement setup.</span>
          </li>
          <li>
            <strong>Funds go live</strong>
            <span>The church creates giving funds and shares QR links in services, posters, and WhatsApp groups.</span>
          </li>
          <li>
            <strong>Members give</strong>
            <span>People give by app, QR, card, EFT, cash record, or approved church workflow.</span>
          </li>
          <li>
            <strong>Leaders reconcile</strong>
            <span>The admin portal keeps transactions, receipts, settlement records, budgets, and exports in one place.</span>
          </li>
        </ol>
      </section>

      <section className="about-operating-system">
        <div>
          <p className="about-kicker">Beyond payments</p>
          <h2>Churpay is growing into the operating system for church life.</h2>
        </div>
        <p>
          Giving is the foundation, but the platform also supports member visibility, Sunday check-ins, projects, church jobs,
          events, volunteers, communications, payroll, statements, and support workflows. The goal is simple: help churches
          spend less time chasing admin and more time serving people.
        </p>
      </section>

      <section className="about-download-panel">
        <div>
          <h2>Download Churpay</h2>
          <p>Churpay is live on Google Play and the iPhone App Store.</p>
        </div>
        <StoreBadgeLinks />
      </section>
    </VesselContentPage>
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
    <VesselContentPage
      eyebrow="Churches"
      title="Book a demo"
      lead="Choose a time and we will confirm the meeting with your church team."
    >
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
    </VesselContentPage>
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
    <VesselContentPage
      eyebrow="Company"
      title="Contact"
      lead="Book onboarding, ask product questions, or request support."
    >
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
        </article>
      </div>
    </VesselContentPage>
  );
}

function LegalPage({ title, children }) {
  return (
    <VesselContentPage eyebrow="Legal" title={title}>
      <article className="card legal-copy">{children}</article>
    </VesselContentPage>
  );
}

function DeleteAccountPage() {
  return (
    <LegalPage title="Churpay Account Deletion Request">
      <p>
        Users may request deletion of their Churpay account and associated personal data by emailing:
      </p>
      <p>
        <a href="mailto:support@churpay.com">support@churpay.com</a>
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

const TERMS_POLICY_FALLBACK = `Last updated: 14 May 2026

Churpay (Pty) Ltd provides software for churches, church staff, members, and guests to manage giving, receipts, church operations, events, communications, check-ins, pastoral care, volunteer coordination, and related administration.

Churpay is not a bank, wallet, deposit-taking institution, or money remittance service. Payment processing, card authorization, bank verification, and settlement services are provided through Paystack and related banking partners.

Accounts and access

Users must provide accurate account information and keep login details secure. Churches and staff are responsible for ensuring staff access, member records, child check-in workflows, pastoral-care workflows, and communication tools are used only for authorized church purposes.

Payments, giving, and receipts

Members and guests may give to church funds, event tickets, external giving links, recurring gifts, saved-card flows, church-recorded cash ledger entries, or other supported giving flows. Payment providers process payment details. Churpay records payment intents, transactions, provider references, receipts, fund allocations, platform fees, provider-fee metadata where available, settlement status, and reconciliation data. Cash ledger entries are recorded by the church for internal reconciliation only; Churpay does not collect, receive, hold, transport, or settle physical cash.

Where saved cards or recurring giving are enabled, the payment provider stores the card authorization. Churpay stores limited authorization metadata such as provider authorization code, card brand, card type, last four digits, expiry month/year, and revocation status. Churpay does not store full card numbers or CVV values.

Fees, communications, and acceptable use

Churpay may charge disclosed platform, transaction, or Churpay Growth subscription fees. Payment providers may charge separate processing, settlement, payout, or banking fees. Churpay supports in-app notifications, push notifications, broadcasts, and WhatsApp-ready consent records where enabled. Churpay may only be used for lawful church giving, church operations, membership administration, event payments, ministry communications, pastoral care, and related administration.

Data, security, and records

Financial, tax, audit, legal, security, and payment-provider records may be retained even after an account is closed where retention is required or reasonably necessary. Churpay may suspend, limit, or terminate access where activity appears unauthorized, fraudulent, high risk, unlawful, or inconsistent with these terms.

Questions, disputes, privacy requests, and account deletion requests can be sent to support@churpay.com.`;

const PRIVACY_POLICY_FALLBACK = `Last updated: 14 May 2026

Churpay respects personal information and processes it in line with applicable privacy laws, including POPIA in South Africa. This policy applies to the Churpay mobile app, churpay.com, the church admin and super-admin portals, public giving links, event registration flows, and related services.

Information we collect

We may collect account and identity information such as name, phone number, email address, password hash, Google sign-in identity details where used, date of birth, profile photo if added, church membership, member ID, role, staff permissions, and account activity.

We may collect church-life and operations information such as address details, WhatsApp number, emergency contact details, household and family relationships, child names and check-in records, attendance, apologies, groups, ministry tags, volunteer terms, pastoral follow-ups, prayer requests, care notes, event registrations, tickets, broadcasts, expenses, statements, and communication history.

We may collect church onboarding and payment information such as church registration documents, bank account details, bank proof documents, logo files, subscription plan, payment-provider setup status, giving and payment records, payment intents, transactions, receipts, fund allocations, recurring-giving settings, and saved-card authorization metadata. Payment providers process full card, bank, and payment instrument details. Churpay does not store full card numbers or CVV values.

We may collect device, security, and usage information such as session tokens, secure-storage preferences, biometric unlock preference, push tokens, platform, device identifier supplied for push-token management, notification read status, app settings, IP address, request metadata, server logs, cookies, cookie consent choices, and analytics where enabled and consented.

How we use and share information

We use information to operate accounts, church membership, giving, receipts, reconciliation, statements, saved-card and recurring-giving flows, check-ins, children check-ins, events, pastoral care, prayer workflows, notifications, broadcasts, support, fraud prevention, security, audit, and legal compliance.

Information may be shared with the relevant church and authorized staff according to role permissions, Paystack and related payment partners, hosting and infrastructure providers, email and notification providers, Expo push notification services, analytics providers where cookies are accepted, Google for Google sign-in, and WhatsApp or messaging providers if enabled and consented.

Cookies, retention, and rights

Churpay uses essential cookies and local storage for security, session, reliability, and consent choices. Analytics storage is denied by default until the website cookie banner is accepted.

We keep information for as long as needed to provide the service and meet legal, tax, finance, audit, regulatory, payment-provider, security, support, and dispute obligations. Users may request access, correction, deletion, or limitation of personal information by contacting support@churpay.com. Some records may need to be handled with the relevant church, and some financial or audit records may need to be retained.`;

const ACCEPTABLE_USE_POLICY_FALLBACK = `Last updated: 14 May 2026

Churpay may only be used for lawful church giving, church administration, member and guest engagement, event payments, check-ins, pastoral care, communications, volunteer coordination, finance reporting, subscriptions, receipts, reconciliation, and related ministry operations.

Churches, administrators, staff, members, and guests must not use Churpay for:

- Illegal, fraudulent, deceptive, or unauthorized activity.
- Personal cash-out, stored-value wallets, money remittance, payday lending, investment schemes, or unapproved financial services.
- Gambling, adult services, weapons, controlled substances, counterfeit goods, sanctions-related activity, or any other activity prohibited by payment providers.
- Deceptive fundraising, misleading fund names, unauthorized campaigns, or collecting money for purposes not approved by the church.
- Harassment, hate, abuse, spam, phishing, impersonation, or unauthorized messaging.
- Uploading false, stolen, harmful, or unlawful documents, images, payment records, member records, child records, or job-application materials.
- Accessing, exporting, or sharing member, child, prayer, care, finance, or payment information without authorization.
- Attempting to bypass authentication, role permissions, payment-provider controls, rate limits, security controls, audit trails, or app-store platform rules.

Churpay may reject onboarding, suspend access, pause payment setup, disable features, remove content, request supporting documents, notify payment providers, or close accounts where activity appears unlawful, unauthorized, fraudulent, high risk, harmful, or inconsistent with this policy.

Questions or reports can be sent to support@churpay.com.`;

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
    <VesselContentPage eyebrow="Status" title="Status">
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
    </VesselContentPage>
  );
}

function PaystackReviewPage() {
  const reviewRows = [
    ["Company", "ChurPay (Pty) Ltd"],
    ["Product", "Churpay is a SaaS platform for churches to manage giving, members, services, events, communications, and finance operations."],
    ["Customers", "Churches and registered church administrators. Members use the mobile app or secure giving links to give to their church."],
    ["Pricing", "Churpay has tiered platform fees: Starter R2.50 + 1.5%, Growth R2.50 + 1.25%, and Church+ R2.50 + 1% per successful transaction. Paystack processing fees are shown separately in finance reporting."],
    ["Support", `WhatsApp ${WHATSAPP_NUMBER_DISPLAY} and support@churpay.com`],
  ];

  const kycItems = [
    "Church name, physical address, church contact person, pastor details, admin full name, admin email, admin phone, requested join code, and login credentials for the church admin account.",
    "CIPC or church registration document where applicable, plus a church logo for identity checks in the app and portal.",
    "Proof of bank account in the church name, confirmed as not older than 3 months before direct settlement approval.",
    "Settlement bank is selected from Paystack’s supported South African bank list where available, so the correct provider bank code is captured for review.",
    "The submitted bank account is verified against the provider-returned account holder name before settlement can be connected.",
    "If the provider-returned holder name does not match the church/ministry name, settlement activation is blocked until corrected.",
    "Selected plan, required launch funds, terms acceptance, privacy/cookie consent, and admin email verification.",
    "Super admin review before church activation, with the ability to approve, reject, request replacement documents, pause settlement, or disable access.",
  ];

  const flowItems = [
    "A church submits onboarding from churpay.com/onboarding.",
    "The admin email is verified before approval.",
    "Churpay reviews church documents, bank proof, church identity, and settlement account holder match before enabling payment collection.",
    "If direct settlement is requested, Churpay creates or connects a payment subaccount only after the primary church bank account is verified.",
    "A member selects their church, fund, amount, and payment method in the app or through a secure giving link.",
    "Paystack processes the payment and the approved church subaccount is used for direct settlement. Churpay records the transaction, receipt, fund, provider reference, and settlement ledger.",
    "Church administrators see transactions, donors, church-recorded cash ledger entries, expenses, statements, and reconciliation in the admin portal. Churpay does not handle physical cash.",
  ];

  return (
    <VesselContentPage
      eyebrow="Payment review"
      title="Paystack review packet"
      lead="A concise overview of Churpay’s SaaS product, KYC process, pricing, payment flow, and dispute handling for payment-provider review."
      actions={(
        <>
          <Link to="/onboarding" className="btn btn-primary">View onboarding</Link>
          <Link to="/pricing" className="btn btn-ghost">View pricing</Link>
        </>
      )}
    >
      <div className="grid-2">
        <article className="card">
          <h2>Business overview</h2>
          <div className="status-list">
            {reviewRows.map(([label, value]) => (
              <p key={label}><strong>{label}:</strong> {value}</p>
            ))}
          </div>
        </article>

        <article className="card">
          <h2>Test access</h2>
          <p>
            Test login details are shared directly with Paystack Reviews by email for security. Publicly posting test
            credentials is avoided so reviewer accounts are not abused.
          </p>
          <p>
            Reviewers can test the web onboarding flow, admin portal, and member giving flow using credentials supplied in
            the activation response email.
          </p>
        </article>
      </div>

      <article className="card">
        <h2>KYC information collected</h2>
        <ul className="feature-list">
          {kycItems.map((item) => <li key={item}>{item}</li>)}
        </ul>
      </article>

      <article className="card">
        <h2>Payment flow</h2>
        <ol className="feature-list">
          {flowItems.map((item) => <li key={item}>{item}</li>)}
        </ol>
        <p className="form-hint">
          Churpay is non-custodial. It does not hold a stored member wallet balance. Paystack processes card/payment
          authorization and settlements are reconciled to the church’s approved, verified bank details.
        </p>
      </article>

      <article className="card">
        <h2>Recent control improvements</h2>
        <ul className="feature-list">
          <li>Personal account-holder names are rejected for church settlement activation.</li>
          <li>Primary bank accounts must be provider-verified before Paystack settlement can be connected.</li>
          <li>Super admins can pause settlement immediately with an audit reason if a bank-account issue is found.</li>
          <li>Bank-account verification metadata is retained for audit: provider, status, returned holder name, returned account number, bank code, timestamp, and error reason.</li>
        </ul>
      </article>

      <div className="grid-2">
        <article className="card">
          <h2>Disputes and refunds</h2>
          <p>
            Disputes are handled through Churpay support and the church administrator. Churpay reviews the transaction
            reference, church, fund, receipt, member record, and payment-provider status before advising the church or
            payment partner.
          </p>
          <p>
            Where a refund or reversal is required, it is handled according to the payment provider’s rules and the church’s
            internal authorization process.
          </p>
        </article>

        <article className="card">
          <h2>Acceptable use</h2>
          <p>
            Churpay is limited to lawful church giving, event payments, membership administration, and ministry operations.
            It does not support gambling, stored-value wallets, cash-out activity, deceptive fundraising, prohibited goods,
            sanctions-related activity, or other restricted use cases.
          </p>
          <Link to="/legal/acceptable-use" className="btn btn-ghost">Read Acceptable Use Policy</Link>
        </article>
      </div>
    </VesselContentPage>
  );
}

function LegacyApiRedirectPage() {
  const location = useLocation();

  useEffect(() => {
    const legacyPath = String(location.pathname || "");
    const checkInPaths = new Set([
      "/check-in",
      "/checkin",
      "/check-in.html",
      "/church-life/check-in",
      "/church-life/check-in.html",
      "/public/check-in.html",
      "/public/church-life/check-in",
      "/public/church-life/check-in.html",
    ]);
    const streamCheckInPaths = new Set(["/stream-checkin.html", "/public/stream-checkin.html"]);
    let path = legacyPath;
    if (legacyPath === "/give" || legacyPath === "/give/") path = "/g/launch";
    if (checkInPaths.has(legacyPath)) path = "/check-in.html";
    if (streamCheckInPaths.has(legacyPath)) path = "/stream-checkin.html";
    const target = new URL(`${path}${location.search}${location.hash}`, API_BASE).toString();
    window.location.replace(target);
  }, [location.hash, location.pathname, location.search]);

  return (
    <VesselContentPage
      eyebrow="Secure flow"
      title="Opening secure page..."
      lead="Redirecting to the secure Churpay flow."
    />
  );
}

function NotFoundPage() {
  return (
    <VesselContentPage
      eyebrow="404"
      title="Page not found"
      lead="The page you requested does not exist."
      actions={<Link to="/" className="btn btn-primary">Go home</Link>}
    />
  );
}

export default function App() {
  useAnalyticsIntegrations();

  return (
    <Layout>
      <Routes>
        <Route path="/" element={<VesselMarketingPage />} />
        <Route path="/growth" element={<VesselMarketingPage />} />
        <Route path="/projects" element={<ProjectsPage />} />
        <Route path="/shop" element={<FundraisingShopPage />} />
        <Route path="/events" element={<EventsPage />} />
        <Route path="/give" element={<LegacyApiRedirectPage />} />
        <Route path="/check-in" element={<LegacyApiRedirectPage />} />
        <Route path="/checkin" element={<LegacyApiRedirectPage />} />
        <Route path="/check-in.html" element={<LegacyApiRedirectPage />} />
        <Route path="/church-life/check-in" element={<LegacyApiRedirectPage />} />
        <Route path="/church-life/check-in.html" element={<LegacyApiRedirectPage />} />
        <Route path="/public/check-in.html" element={<LegacyApiRedirectPage />} />
        <Route path="/public/church-life/check-in" element={<LegacyApiRedirectPage />} />
        <Route path="/public/church-life/check-in.html" element={<LegacyApiRedirectPage />} />
        <Route path="/stream-checkin.html" element={<LegacyApiRedirectPage />} />
        <Route path="/public/stream-checkin.html" element={<LegacyApiRedirectPage />} />
        <Route path="/g/:joinCode" element={<LegacyApiRedirectPage />} />
        <Route path="/o/:orderRef" element={<LegacyApiRedirectPage />} />
        <Route path="/l/:token" element={<LegacyApiRedirectPage />} />
        <Route path="/app" element={<AppHubPage />} />
        <Route path="/app/member" element={<MemberAccessPage />} />
        <Route path="/churches" element={<ChurchesPage />} />
        <Route path="/members" element={<MemberAccessPage />} />
        <Route path="/jobs" element={<JobsPage />} />
        <Route
          path="/careers"
          element={(
            <JobsPage
              scope="churpay"
              eyebrow="ChurPay careers"
              title="ChurPay Jobs"
              lead="Open roles from the ChurPay team. Church-posted roles live separately under Church Jobs."
              emptyTitle="No ChurPay roles right now"
              emptyBody="Check again later for roles from the ChurPay team."
            />
          )}
        />
        <Route path="/jobs/:slug" element={<JobDetailPage />} />
        <Route path="/book-demo" element={<BookDemoPage />} />
        <Route path="/onboarding" element={<ChurchOnboardingPage />} />
        <Route path="/pricing" element={<VesselMarketingPage initialSection="pricing" />} />
        <Route path="/security" element={<VesselMarketingPage initialSection="security" />} />
        <Route path="/about" element={<AboutPage />} />
        <Route path="/contact" element={<ContactPage />} />
        <Route
          path="/legal/terms"
          element={(
            <LegalDocumentPage
              docKey="terms"
              fallbackTitle="Terms and Conditions"
              fallbackBody={renderPlainTextBody(TERMS_POLICY_FALLBACK)}
            />
          )}
        />
        <Route
          path="/legal/privacy"
          element={(
            <LegalDocumentPage
              docKey="privacy"
              fallbackTitle="Privacy Policy"
              fallbackBody={renderPlainTextBody(PRIVACY_POLICY_FALLBACK)}
            />
          )}
        />
        <Route
          path="/legal/acceptable-use"
          element={(
            <LegalDocumentPage
              docKey="acceptable-use"
              fallbackTitle="Acceptable Use Policy"
              fallbackBody={renderPlainTextBody(ACCEPTABLE_USE_POLICY_FALLBACK)}
            />
          )}
        />
        <Route path="/delete-account" element={<DeleteAccountPage />} />
        <Route path="/status" element={<StatusPage />} />
        <Route path="/paystack-review" element={<PaystackReviewPage />} />
        <Route path="*" element={<NotFoundPage />} />
      </Routes>
    </Layout>
  );
}
