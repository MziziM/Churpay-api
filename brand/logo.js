// brand/logo.js - Official Churpay logo usage
// All surfaces should source the shared lockup/mark from here.

const lockupPng = require("../assets/churpay-logo.png");
const markPng = require("../assets/generated/churpay-mark-transparent.png");
import { lockupSvgXml, markSvgXml } from "./logo-svg.js";

export const Logo = {
  pngSource: lockupPng,
  logoSource: lockupPng,
  markSource: markPng,
  svgXml: lockupSvgXml,
  markSvgXml: markSvgXml,
  aspectRatio: 4.3287,
  sizes: {
    sm: 32,
    md: 44,
    lg: 64,
  },
  usage: {
    lightBg: {
      recommendedBg: "#FFFFFF",
      preferredText: "#000000",
    },
    darkBg: {
      recommendedBg: "#000000",
      preferredText: "#FFFFFF",
    },
  },
};
