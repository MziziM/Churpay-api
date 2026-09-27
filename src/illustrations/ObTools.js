// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObToolsRatio = 64 / 60;

export default function ObTools({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObToolsRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={22} ry={2.5} fill={c.grey} />
      <Path d="M14 48L40 22" stroke={c.skin2} strokeWidth={6} strokeLinecap="round" />
      <Path d="M36 12l10-4 6 6-4 10-8 2-6-6z" fill={c.ink2} /><Rect x={40} y={13} width={8} height={7} fill={c.ink} transform="rotate(45 44 16.5)" />
      <Path d="M50 48L24 22" stroke={c.ink} strokeWidth={6} strokeLinecap="round" />
      <Circle cx={20} cy={18} r={8} fill={c.primary} /><Circle cx={20} cy={18} r={3.5} fill={c.pale} />
    </Svg>
  );
}
