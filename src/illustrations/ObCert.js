// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObCertRatio = 64 / 60;

export default function ObCert({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObCertRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Rect x={10} y={4} width={44} height={54} rx={6} fill={c.white} />
      <Rect x={10} y={4} width={44} height={54} rx={6} fill="none" stroke={c.grey} strokeWidth={2} />
      <Rect x={18} y={14} width={28} height={4} rx={2} fill={c.ink} />
      <Rect x={18} y={22} width={20} height={3} rx={1.5} fill={c.grey} />
      <Rect x={18} y={29} width={24} height={3} rx={1.5} fill={c.grey} />
      <Rect x={18} y={36} width={16} height={3} rx={1.5} fill={c.grey} />
      <Circle cx={42} cy={46} r={9} fill={c.primary} />
      <Path d="M38 46l3 3 5-6" fill="none" stroke={c.white} strokeWidth={2.2} strokeLinecap="round" />
      <Path d="M38 54l-3 8 5-3 5 3-3-8" fill={c.primaryDark} />
    </Svg>
  );
}
