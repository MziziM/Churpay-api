// UI scale (2026-09-11): the member app is a copy of the locked prototype, which was drawn on a
// 368-point screen. Every size in the rebuilt screens goes through ui() so wider phones show the
// same proportions instead of the same points.
//
// Folding phones (2026-09-21): the narrow cover screen of a book-style fold is about 344 points, so
// the scale may now go a little below 1 instead of clipping the 368-point design; on the wide inner
// screen the content sits in a centred column (see Screen.js) and the scale is taken from that
// column, not from the whole display. ui() reads the window each time it is called and the screens
// build their styles while rendering, so a fold or unfold only needs a re-render: the root component
// calls useLayoutWidth() for that.
import { useSyncExternalStore } from "react";
import { Dimensions, useWindowDimensions } from "react-native";

export const UI_BASE_WIDTH = 368;
export const UI_MIN_SCALE = 0.92;
export const UI_MAX_SCALE = 1.25;
export const UI_WIDE_MIN_WIDTH = 600; // from here up the screen is "wide": an unfolded phone or a tablet
// The centred column on any wide screen. An open Pixel Fold is 841 points wide (wider than tall), so "wide" cannot stop
// at tablet width: every wide window gets the column unless a screen passes its own maxWidth (the kiosk does).
export const UI_CONTENT_MAX_WIDTH = 560;
// A phone turned on its side is wide but short (about 400 points tall): there the column is narrower and nothing is
// scaled up, so the picture at the top does not fill the whole screen.
export const UI_SHORT_HEIGHT = 520;
export const UI_SHORT_CONTENT_MAX_WIDTH = 440;

// Tablets (2026-09-21): a 13" iPad is 1032 x 1376 points, so the centred 560-point column left about half the screen
// empty. A tablet page is laid out as two columns instead — see TwoColumns in Screen.js. A tablet is wide AND tall:
// an open Pixel Fold is 841 points wide but only about 740 tall, and a phone on its side is wider still, so width
// alone would hand a folding phone a layout meant for an iPad.
export const UI_TABLET_MIN_WIDTH = 820;
export const UI_TABLET_MIN_HEIGHT = 980;
export const UI_TABLET_MAX_SCALE = 1.35;
// The left column carries the screen the phone already has; the right column carries what the phone can only reach
// by scrolling. 0.615 puts the split where the mockup put it (586 / 366 on a 13" iPad).
export const UI_TABLET_LEFT_SHARE = 0.615;

// The width of the app's own root view, measured by the root component's onLayout. React Native's Dimensions are
// not always told when an Android fold closes (wide inner screen back to the narrow cover: measured on the emulator,
// 673 stayed 673 while the views were already laid out at 344), so the measured root width is the source of truth
// and Dimensions is only the value before the first layout.
let measuredWidth = 0;
let measuredHeight = 0;
const listeners = new Set();
export const setMeasuredWindowWidth = (value, heightValue) => {
  const next = Math.round((Number(value) || 0) * 2) / 2;
  const nextHeight = Math.round((Number(heightValue) || 0) * 2) / 2;
  const widthChanged = next > 0 && Math.abs(next - measuredWidth) >= 1;
  const heightChanged = nextHeight > 0 && Math.abs(nextHeight - measuredHeight) >= 1;
  if (widthChanged) measuredWidth = next;
  if (heightChanged) measuredHeight = nextHeight;
  if (widthChanged || heightChanged) listeners.forEach((listener) => listener());
};
const windowHeight = () => measuredHeight || Number(Dimensions.get("window").height) || 800;
const isShortWindow = () => windowHeight() < UI_SHORT_HEIGHT;

/** True on a real tablet: wide enough for two columns and tall enough not to be a folding phone or a phone on its side. */
export const isTabletWindow = () => windowWidth() >= UI_TABLET_MIN_WIDTH && windowHeight() >= UI_TABLET_MIN_HEIGHT;

/** Page padding, gap and the two column widths for a tablet page. */
export const tabletColumns = (width) => {
  const w = Number(width) || windowWidth();
  const pad = Math.max(20, Math.min(34, Math.round(w * 0.027)));
  const gap = Math.max(18, Math.min(30, Math.round(w * 0.025)));
  const inner = Math.max(0, w - pad * 2 - gap);
  const left = Math.round(inner * UI_TABLET_LEFT_SHARE);
  return { pad, gap, left, right: inner - left };
};

/** The full content width of a tablet page: the window less the page margins. Since 2026-09-23 a tablet page is
 *  one wide column (founder: "let them be wide instead of moving things to left or right"), not two. */
export const tabletInnerWidth = (width) => {
  const w = Number(width) || windowWidth();
  return Math.max(0, w - tabletColumns(w).pad * 2);
};

/** The widest the content column gets in the current window. */
export const contentColumnMaxWidth = () =>
  isTabletWindow() ? tabletInnerWidth() : isShortWindow() ? UI_SHORT_CONTENT_MAX_WIDTH : UI_CONTENT_MAX_WIDTH;
const subscribe = (listener) => { listeners.add(listener); return () => listeners.delete(listener); };
export const windowWidth = () => measuredWidth || Number(Dimensions.get("window").width) || UI_BASE_WIDTH;

/** The window width, live. Use this instead of useWindowDimensions().width when a layout is worked out from it. */
export const useWindowWidth = () => {
  const reported = useWindowDimensions().width; // still subscribes, so a change React Native does report re-renders too
  const measured = useSyncExternalStore(subscribe, () => measuredWidth);
  useSyncExternalStore(subscribe, () => measuredHeight); // a turn changes the height as well: re-render for it too
  return measured || reported || UI_BASE_WIDTH;
};

/** The window height, live (same source as useWindowWidth). */
export const useWindowHeight = () => {
  const reported = useWindowDimensions().height;
  const measured = useSyncExternalStore(subscribe, () => measuredHeight);
  return measured || reported || 800;
};

export const uiScaleForWidth = (width) => {
  const w = Number(width) || UI_BASE_WIDTH;
  const column = w >= UI_WIDE_MIN_WIDTH ? Math.min(w, contentColumnMaxWidth()) : w;
  // A tablet scales from its left column, so type and touch targets grow with the bigger screen instead of staying
  // at phone size. Everything else keeps the phone ceiling.
  const most = isTabletWindow() ? UI_TABLET_MAX_SCALE : isShortWindow() ? 1 : UI_MAX_SCALE;
  return Math.min(most, Math.max(UI_MIN_SCALE, column / UI_BASE_WIDTH));
};
export const uiScale = () => uiScaleForWidth(windowWidth());
export const ui = (n) => (typeof n === "number" ? Math.round(n * uiScale() * 2) / 2 : n);

/** The width a screen's content really has: the centred column on an unfolded phone, the window everywhere else.
 *  Use it wherever a tile or page width is worked out from the window width. */
export const contentWidthFor = (width) => {
  const w = Number(width) || UI_BASE_WIDTH;
  return w >= UI_WIDE_MIN_WIDTH ? Math.min(w, contentColumnMaxWidth()) : w;
};

/** The width a row of tiles really has. On a phone the page gutter still has to come off the content width; on a
 *  tablet the column is already inside the gutter, so taking it off again would leave a gap at the end of the row. */
export const tileRowWidth = (width, gutter) =>
  isTabletWindow() ? tabletInnerWidth(width) : contentWidthFor(width) - gutter;

/** How many tiles fit across a row: the phone's count on a phone; on a tablet as many as keep each tile near
 *  the width it has on a phone (~180pt), so a full-width row gains tiles instead of growing them. */
export const tilesAcross = (phoneCount, width) =>
  isTabletWindow() ? Math.max(phoneCount, Math.floor(tabletInnerWidth(width) / 180)) : phoneCount;

/** Call once in the root component: re-renders the tree when the window changes (fold, unfold, split screen). */
export const useLayoutWidth = () => useWindowWidth();

/** True on a tablet, live: re-renders when the window changes (a turn, split screen, an external display). */
export const useIsTablet = () => {
  const width = useWindowWidth();
  const height = useWindowHeight();
  return width >= UI_TABLET_MIN_WIDTH && height >= UI_TABLET_MIN_HEIGHT;
};
