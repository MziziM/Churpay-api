// Illustration palettes. Source of truth for the old role colours: brand/illustration-palettes.json.
// Sunday objects (the new look, founder 2026-11-11) need only three colours: the line (ink), the paper and the plate.
// The plate follows the church's picture palette; "churpay-teal" is the new default for a church that has not chosen
// one. Art still drawn in roles (il-sunday, until its screens move to the new look) keeps the old role colours;
// churpay-teal borrows Soweto sunset's roles for it, so that art looks as it did.
import React, { createContext, useContext, useMemo } from 'react';
import { useColorScheme } from 'react-native';
import { forcedSchemeNow } from '../components/newlook/tokens';
import palettes from '../../brand/illustration-palettes.json';

export const DEFAULT_PALETTE = 'churpay-teal';
const ROLE_FALLBACK = palettes.default; // 'soweto-sunset'
export const PALETTE_NAMES = ['churpay-teal', ...Object.keys(palettes.palettes)];

// the plate colour per palette: the demo's picture colours (Churpay teal, Soweto sunset, Highveld, Jozi market, Grey only)
export const PLATES = {
  'churpay-teal': '#9ED9CF',
  'soweto-sunset': '#F2B8A3',
  highveld: '#F2CE8F',
  'jozi-market': '#C9CCFF',
  'black-white': '#D9DDDB',
};
const SO_LIGHT = { ink: '#121514', paper: '#FFFFFF' };
const SO_DARK = { ink: '#F4F5F3', paper: '#1B1F1E' };
const SKIN_BW = ['#4A5058', '#7C838B', '#A5ABB2'];

export function resolvePalette(name = DEFAULT_PALETTE, dark = false) {
  const p = palettes.palettes[name] || palettes.palettes[ROLE_FALLBACK];
  const cols = dark && p.dark ? p.dark : p.light;
  const c = {};
  palettes.roles.forEach((role, i) => { c[role] = cols[i]; });
  const skin = name === 'black-white' ? SKIN_BW : palettes.skin;
  skin.forEach((hex, i) => { c[`skin${i}`] = hex; });
  c.brand = palettes.brandCameo; // spaza sign stays Churpay teal in every palette
  c.white = dark ? '#F4F1DE' : '#FFFFFF';
  // Sunday objects
  const so = dark ? SO_DARK : SO_LIGHT;
  // founder 2026-11-11: "everything going forward should be like artifacts with churpay teal color" — every church is teal
  c.plate = PLATES['churpay-teal'];
  c.soInk = so.ink;
  c.soPaper = so.paper;
  return c;
}

const IllustrationContext = createContext({ palette: DEFAULT_PALETTE, dark: undefined });

/** Wrap the app once; pass the church's `illustrationPalette` setting and the colour scheme. */
export function IllustrationProvider({ palette = DEFAULT_PALETTE, dark, children }) {
  const value = useMemo(() => ({ palette: palette || DEFAULT_PALETTE, dark }), [palette, dark]);
  return <IllustrationContext.Provider value={value}>{children}</IllustrationContext.Provider>;
}

export function usePalette(paletteOverride, darkOverride) {
  const ctx = useContext(IllustrationContext);
  const palette = paletteOverride || ctx.palette;
  // no one said light or dark: the drawing follows the phone, like the page it sits on (a dark line on a dark card
  // was invisible). The door and kids tablets are held light.
  const phone = useColorScheme();
  const dark = darkOverride ?? ctx.dark ?? (forcedSchemeNow() || phone) === 'dark';
  return useMemo(() => resolvePalette(palette, dark), [palette, dark]);
}

/** The three colours a Sunday objects drawing uses: { plate, ink, paper }. */
export function useSundayObjects(paletteOverride, darkOverride) {
  const c = usePalette(paletteOverride, darkOverride);
  return useMemo(() => ({ plate: c.plate, ink: c.soInk, paper: c.soPaper }), [c]);
}
