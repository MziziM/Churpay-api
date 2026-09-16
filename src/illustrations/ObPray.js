// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObPrayRatio = 64 / 60;

export default function ObPray({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObPrayRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={20} ry={2.5} fill={c.grey} />
      <Rect x={12} y={46} width={18} height={11} rx={4} fill={c.primary} />
      <Rect x={34} y={46} width={18} height={11} rx={4} fill={c.primary} />
      <Path d="M16 48V26c0-4 3-6 6-6h9v28z" fill={c.skin1} />
      <Path d="M48 48V26c0-4-3-6-6-6h-9v28z" fill={c.skin2} />
      <Rect x={19} y={8} width={5} height={16} rx={2.5} fill={c.skin1} />
      <Rect x={25} y={5} width={5} height={19} rx={2.5} fill={c.skin1} />
      <Rect x={34} y={5} width={5} height={19} rx={2.5} fill={c.skin2} />
      <Rect x={40} y={8} width={5} height={16} rx={2.5} fill={c.skin2} />
      <Rect x={30} y={6} width={4} height={42} rx={2} fill={c.skin0} />
      <Rect x={22} y={30} width={9} height={5} rx={2.5} fill={c.skin0} />
      <Rect x={33} y={30} width={9} height={5} rx={2.5} fill={c.skin0} />
      <Circle cx={32} cy={2.5} r={1.8} fill={c.primaryLight} />
      <Circle cx={14} cy={9} r={1.5} fill={c.primaryLight} />
      <Circle cx={50} cy={9} r={1.5} fill={c.primaryLight} />
    </Svg>
  );
}
