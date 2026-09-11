// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObGlobeRatio = 64 / 60;

export default function ObGlobe({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObGlobeRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Circle cx={32} cy={28} r={23} fill={c.primaryLight} />
      <Path d="M26 12c5 0 9 2 10 6s-2 6-1 10 6 6 4 10-8 4-11 2-3-6-6-8-8-2-8-8 5-12 12-12z" fill={c.primaryDark} />
      <Path d="M42 14c3 1 5 3 5 6s-3 3-4 1-3-6-1-7z" fill={c.primaryDark} />
      <Ellipse cx={32} cy={28} rx={23} ry={9} fill="none" stroke={c.white} strokeWidth={1.2} opacity={.55} />
      <Path d="M32 5v46" stroke={c.white} strokeWidth={1.2} opacity={.55} />
      <Rect x={24} y={52} width={16} height={4} rx={2} fill={c.ink} />
      <Rect x={30} y={48} width={4} height={5} fill={c.ink} />
    </Svg>
  );
}
