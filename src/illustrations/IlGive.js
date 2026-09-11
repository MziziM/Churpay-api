// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const IlGiveRatio = 160 / 150;

export default function IlGive({ width = 160, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / IlGiveRatio;
  return (
    <Svg viewBox="0 0 160 150" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={80} cy={142} rx={56} ry={5} fill={c.pale} />
      <Path d="M80 104c-26-16-40-30-40-48 0-12 9-20 20-20 8 0 15 4 20 12 5-8 12-12 20-12 11 0 20 8 20 20 0 18-14 32-40 48z" fill={c.primary} />
      <Path d="M62 50c-6 0-10 4-10 10" fill="none" stroke={c.white} strokeWidth={4} strokeLinecap="round" opacity={.7} />
      <Path d="M16 92c0-8 6-12 12-12h18c6 0 10 4 10 10v18c0 10-6 18-14 22l-18 8c-6 2-12-2-12-8z" fill={c.skin1} />
      <Path d="M22 96c4-4 10-4 14 0M30 88c4-4 10-4 14 0" fill="none" stroke={c.skin0} strokeWidth={3} strokeLinecap="round" />
      <Path d="M144 92c0-8-6-12-12-12h-18c-6 0-10 4-10 10v18c0 10 6 18 14 22l18 8c6 2 12-2 12-8z" fill={c.skin1} />
      <Path d="M138 96c-4-4-10-4-14 0M130 88c-4-4-10-4-14 0" fill="none" stroke={c.skin0} strokeWidth={3} strokeLinecap="round" />
      <Rect x={6} y={122} width={40} height={18} rx={6} fill={c.primary} />
      <Rect x={114} y={122} width={40} height={18} rx={6} fill={c.primary} />
    </Svg>
  );
}
