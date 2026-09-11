import React from "react";
import { createRoot } from "react-dom/client";
import { BrowserRouter } from "react-router-dom";
import App from "./App";
import "./styles.css";
import "../../brand/experience.css";
import "./experience.css";

if ("serviceWorker" in navigator && import.meta.env.PROD) {
  window.addEventListener("load", () => {
    navigator.serviceWorker.getRegistrations().then((registrations) => {
      registrations.forEach((registration) => {
        registration.unregister().catch(() => {
          // Ignore unregistration errors so app flow stays unaffected.
        });
      });
    }).catch(() => {
      // Ignore teardown errors so app flow stays unaffected.
    });

    if ("caches" in window) {
      caches.keys().then((keys) => {
        keys.forEach((key) => {
          if (String(key).startsWith("churpay-")) {
            caches.delete(key).catch(() => {
              // Ignore cache cleanup errors so app flow stays unaffected.
            });
          }
        });
      }).catch(() => {
        // Ignore cache teardown errors so app flow stays unaffected.
      });
    }
  });
}

createRoot(document.getElementById("root")).render(
  <React.StrictMode>
    <BrowserRouter>
      <App />
    </BrowserRouter>
  </React.StrictMode>
);
