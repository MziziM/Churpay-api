// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObFridgeRatio = 64 / 60;

export default function ObFridge({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObFridgeRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={20} ry={2.5} fill={c.grey} />
      <Rect x={16} y={4} width={32} height={50} rx={4} fill={c.white} /><Rect x={16} y={4} width={32} height={50} rx={4} fill="none" stroke={c.road2} strokeWidth={1.5} />
      <Rect x={16} y={22} width={32} height={2} fill={c.grey} />
      <Rect x={21} y={10} width={3} height={8} rx={1.5} fill={c.ink} /><Rect x={21} y={28} width={3} height={14} rx={1.5} fill={c.ink} />
      <Rect x={30} y={30} width={12} height={8} rx={2} fill={c.sky} /><Circle cx={40} cy={12} r={3} fill={c.primary} />
    </Svg>
  );
}
