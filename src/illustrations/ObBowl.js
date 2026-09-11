// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObBowlRatio = 80 / 76;

export default function ObBowl({ width = 80, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObBowlRatio;
  return (
    <Svg viewBox="0 0 80 76" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={40} cy={38} rx={32} ry={10} fill={c.grey2} />
      <Path d="M8 38c0 18 14 30 32 30s32-12 32-30z" fill={c.ink} />
      <Ellipse cx={40} cy={38} rx={32} ry={10} fill={c.grey} />
      <Ellipse cx={30} cy={36} rx={12} ry={6} fill={c.white} />
      <Ellipse cx={48} cy={38} rx={11} ry={6} fill={c.primary} />
      <Circle cx={54} cy={32} r={4} fill={c.primaryLight} />
      <Circle cx={24} cy={33} r={3} fill={c.pale} />
      <Rect x={62} y={20} width={4} height={26} rx={2} fill={c.ink2} transform="rotate(20 64 33)" />
    </Svg>
  );
}
