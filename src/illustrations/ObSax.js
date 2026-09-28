// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObSaxRatio = 64 / 60;

export default function ObSax({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObSaxRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={34} cy={57} rx={18} ry={2.5} fill={c.grey} />
      <Path d="M22 14h7l3 30c0 4 3 6 5 6s4-2 4-5V32h-3l1-4h12l-1 4h-3v13c0 6-5 10-11 10s-10-4-11-10z" fill={c.primaryLight} />
      <Path d="M22 15c0-6 4-9 10-10l3 1v3c-5 1-7 3-6 6z" fill={c.primaryLight} />
      <Path d="M34 5l7-2 1 3.4-7 2z" fill={c.ink} />
      <Rect x={37} y={26.5} width={15} height={4} rx={2} fill={c.primary} />
      <Path d="M30 18l2 22" stroke={c.primary} strokeWidth={1.4} strokeLinecap="round" />
      <G fill={c.primaryDark}><Circle cx={26} cy={20} r={2} /><Circle cx={26.6} cy={26} r={2} /><Circle cx={27.2} cy={32} r={2} /><Circle cx={27.8} cy={38} r={2} /><Circle cx={36} cy={48} r={2} /></G>
    </Svg>
  );
}
