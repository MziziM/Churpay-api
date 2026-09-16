// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObBellRatio = 64 / 60;

export default function ObBell({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObBellRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={20} ry={2.5} fill={c.grey} />
      <Circle cx={32} cy={8} r={3.2} fill={c.ink} />
      <Path d="M32 9c-11 0-16 8-16 18v11l-6 7h44l-6-7V27c0-10-5-18-16-18z" fill={c.primaryLight} />
      <Rect x={22} y={18} width={4} height={14} rx={2} fill={c.white} />
      <Rect x={9} y={44} width={46} height={4.5} rx={2.25} fill={c.primary} />
      <Circle cx={32} cy={53} r={4.2} fill={c.ink} />
      <Circle cx={49} cy={12} r={6} fill={c.primary} />
    </Svg>
  );
}
