// Illustration palettes. Source of truth: brand/illustration-palettes.json.
// Artwork is authored in "source roles" (teal); a church palette maps each role to a colour.
import React, { createContext, useContext, useMemo } from 'react';
import palettes from '../../brand/illustration-palettes.json';

export const DEFAULT_PALETTE = palettes.default; // 'soweto-sunset'
export const PALETTE_NAMES = Object.keys(palettes.palettes);
const SKIN_BW = ['#4A5058', '#7C838B', '#A5ABB2'];

export function resolvePalette(name = DEFAULT_PALETTE, dark = false) {
  const p = palettes.palettes[name] || palettes.palettes[DEFAULT_PALETTE];
  const cols = dark && p.dark ? p.dark : p.light;
  const c = {};
  palettes.roles.forEach((role, i) => { c[role] = cols[i]; });
  const skin = name === 'black-white' ? SKIN_BW : palettes.skin;
  skin.forEach((hex, i) => { c[`skin${i}`] = hex; });
  c.brand = palettes.brandCameo; // spaza sign stays Churpay teal in every palette
  c.white = dark ? '#F4F1DE' : '#FFFFFF';
  return c;
}

const IllustrationContext = createContext({ palette: DEFAULT_PALETTE, dark: false });

/** Wrap the app once; pass the church's `illustrationPalette` setting and the colour scheme. */
export function IllustrationProvider({ palette = DEFAULT_PALETTE, dark = false, children }) {
  const value = useMemo(() => ({ palette, dark }), [palette, dark]);
  return <IllustrationContext.Provider value={value}>{children}</IllustrationContext.Provider>;
}

export function usePalette(paletteOverride, darkOverride) {
  const ctx = useContext(IllustrationContext);
  const palette = paletteOverride || ctx.palette;
  const dark = darkOverride ?? ctx.dark;
  return useMemo(() => resolvePalette(palette, dark), [palette, dark]);
}
