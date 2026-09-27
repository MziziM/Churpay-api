// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObGeneratorRatio = 64 / 60;

export default function ObGenerator({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObGeneratorRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={26} ry={2.5} fill={c.grey} />
      <Rect x={8} y={18} width={48} height={28} rx={4} fill={c.ink} />
      <Rect x={12} y={22} width={18} height={20} rx={2} fill={c.ink2} /><Rect x={34} y={22} width={18} height={8} rx={2} fill={c.primary} />
      <Circle cx={43} cy={37} r={4} fill={c.primaryLight} /><Rect x={14} y={26} width={14} height={2} rx={1} fill={c.grey} /><Rect x={14} y={31} width={14} height={2} rx={1} fill={c.grey} />
      <Rect x={46} y={8} width={5} height={10} rx={1} fill={c.ink2} />
      <Path d="M52 6c2-2 4 0 3 2s1 4 3 2" fill="none" stroke={c.road2} strokeWidth={1.8} strokeLinecap="round" />
      <Circle cx={16} cy={49} r={5} fill={c.ink2} /><Circle cx={48} cy={49} r={5} fill={c.ink2} />
    </Svg>
  );
}
