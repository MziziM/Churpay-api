// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObProjectorRatio = 64 / 60;

export default function ObProjector({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObProjectorRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={24} ry={2.5} fill={c.grey} />
      <Rect x={6} y={4} width={52} height={4} rx={2} fill={c.ink} /><Rect x={10} y={8} width={44} height={26} fill={c.sky} />
      <Path d="M22 26l6-8 5 5 6-9 8 12z" fill={c.white} opacity={.9} />
      <Path d="M24 34l16 14H8z" fill={c.pale} opacity={.9} />
      <Rect x={34} y={40} width={24} height={12} rx={4} fill={c.ink2} /><Circle cx={41} cy={46} r={4} fill={c.primaryLight} /><Circle cx={41} cy={46} r={1.8} fill={c.ink} /><Rect x={48} y={44} width={7} height={4} rx={1} fill={c.primary} />
    </Svg>
  );
}
