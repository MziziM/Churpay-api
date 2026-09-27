// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObChairRatio = 64 / 60;

export default function ObChair({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObChairRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={20} ry={2.5} fill={c.grey} />
      <Rect x={18} y={6} width={28} height={22} rx={6} fill={c.primary} /><Rect x={22} y={10} width={20} height={4} rx={2} fill={c.pale} opacity={.8} />
      <Rect x={14} y={30} width={36} height={8} rx={3} fill={c.primaryDark} />
      <G stroke={c.ink} strokeWidth={3.5} strokeLinecap="round" fill="none"><Path d="M18 38v16M46 38v16M18 46h28" /></G>
    </Svg>
  );
}
