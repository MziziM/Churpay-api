// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { G, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObCalRatio = 64 / 60;

export default function ObCal({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObCalRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Rect x={6} y={10} width={52} height={48} rx={8} fill={c.white} />
      <Rect x={6} y={10} width={52} height={16} rx={8} fill={c.ink} />
      <Rect x={6} y={20} width={52} height={6} fill={c.ink} />
      <Rect x={16} y={4} width={6} height={12} rx={3} fill={c.primary} />
      <Rect x={42} y={4} width={6} height={12} rx={3} fill={c.primary} />
      <G fill={c.grey}>
        <Rect x={14} y={32} width={8} height={7} rx={2} />
        <Rect x={28} y={32} width={8} height={7} rx={2} />
        <Rect x={42} y={32} width={8} height={7} rx={2} />
        <Rect x={14} y={44} width={8} height={7} rx={2} />
        <Rect x={42} y={44} width={8} height={7} rx={2} />
      </G>
      <Rect x={28} y={44} width={8} height={7} rx={2} fill={c.primary} />
      <Rect x={6} y={56} width={52} height={2} fill={c.grey} />
    </Svg>
  );
}
