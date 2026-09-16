// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObProfileRatio = 64 / 60;

export default function ObProfile({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObProfileRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={24} ry={2.5} fill={c.grey} />
      <Rect x={8} y={10} width={48} height={42} rx={7} fill={c.white} />
      <Rect x={8} y={10} width={48} height={42} rx={7} fill="none" stroke={c.grey} strokeWidth={2} />
      <Circle cx={22} cy={27} r={7} fill={c.skin1} />
      <Path d="M15 26c0-9 14-10 14-1-2-2-7-3-14 1z" fill={c.ink} />
      <Path d="M11 44c0-7 5-11 11-11s11 4 11 11z" fill={c.primary} />
      <Rect x={35} y={21} width={14} height={3.5} rx={1.75} fill={c.ink} />
      <Rect x={35} y={28} width={11} height={3} rx={1.5} fill={c.grey} />
      <Rect x={35} y={34} width={13} height={3} rx={1.5} fill={c.grey} />
      <Circle cx={48} cy={44} r={4.5} fill={c.primaryLight} />
    </Svg>
  );
}
