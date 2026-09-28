// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObTromboneRatio = 64 / 60;

export default function ObTrombone({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObTromboneRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={26} ry={2.5} fill={c.grey} />
      <Path d="M20 22H50a6 6 0 0 1 0 12H44" fill="none" stroke={c.primaryLight} strokeWidth={3.4} />
      <Path d="M44 34H10a4.5 4.5 0 0 0 0 9h31" fill="none" stroke={c.primaryLight} strokeWidth={3.4} />
      <Path d="M22 22l-13-8v16z" fill={c.primaryLight} /><Ellipse cx={8} cy={22} rx={3} ry={9.5} fill={c.primary} />
      <Rect x={29} y={22} width={3} height={12} fill={c.primaryDark} /><Rect x={24} y={34} width={3} height={9} fill={c.primaryDark} />
      <Rect x={41} y={41} width={7} height={4} rx={1.5} fill={c.ink} />
      <Circle cx={56} cy={28} r={2} fill={c.primary} />
    </Svg>
  );
}
