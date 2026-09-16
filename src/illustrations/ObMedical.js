// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Ellipse, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObMedicalRatio = 64 / 60;

export default function ObMedical({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObMedicalRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={24} ry={2.5} fill={c.grey} />
      <Rect x={24} y={5} width={16} height={9} rx={4.5} fill={c.ink} />
      <Rect x={9} y={12} width={46} height={42} rx={9} fill={c.white} />
      <Rect x={9} y={12} width={46} height={42} rx={9} fill="none" stroke={c.grey} strokeWidth={2} />
      <Rect x={28} y={21} width={8} height={24} rx={2.5} fill={c.primary} />
      <Rect x={20} y={29} width={24} height={8} rx={2.5} fill={c.primary} />
    </Svg>
  );
}
