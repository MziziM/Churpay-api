// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObMicRatio = 64 / 60;

export default function ObMic({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObMicRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={16} ry={2.5} fill={c.grey} />
      <Rect x={24} y={4} width={16} height={26} rx={8} fill={c.ink} />
      <Path d="M27 11h10M27 16h10M27 21h10" stroke={c.white} strokeWidth={1.4} strokeLinecap="round" opacity={.8} />
      <Path d="M20 20v4c0 7 5 12 12 12s12-5 12-12v-4" fill="none" stroke={c.ink2} strokeWidth={3} strokeLinecap="round" />
      <Rect x={30} y={36} width={4} height={12} fill={c.ink2} /><Rect x={20} y={48} width={24} height={5} rx={2.5} fill={c.primary} />
      <Circle cx={49} cy={10} r={5} fill={c.primaryLight} />
    </Svg>
  );
}
