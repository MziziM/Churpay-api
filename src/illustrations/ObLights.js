// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObLightsRatio = 64 / 60;

export default function ObLights({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObLightsRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={22} ry={2.5} fill={c.grey} />
      <Path d="M20 26L4 56h56L44 26z" fill={c.primaryLight} opacity={.7} />
      <Rect x={6} y={4} width={52} height={4} rx={2} fill={c.ink} />
      <Rect x={30} y={8} width={4} height={6} fill={c.ink2} />
      <Path d="M20 14h24l-2 12H22z" fill={c.ink} /><Rect x={22} y={26} width={20} height={4} rx={2} fill={c.primary} />
      <Circle cx={12} cy={18} r={3} fill={c.primary} /><Circle cx={52} cy={18} r={3} fill={c.primary} />
    </Svg>
  );
}
