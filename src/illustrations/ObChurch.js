// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObChurchRatio = 64 / 60;

export default function ObChurch({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObChurchRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Path d="M6 30l26-18 26 18v28H6z" fill={c.grey2} />
      <Path d="M4 32l28-20 28 20" fill="none" stroke={c.primary} strokeWidth={4} strokeLinejoin="round" />
      <Rect x={24} y={10} width={16} height={48} fill={c.primary} />
      <Path d="M24 10l8-8 8 8z" fill={c.primaryDark} />
      <Rect x={31} y={-2} width={2} height={7} fill={c.primaryDark} />
      <Rect x={28.5} y={0} width={7} height={2} fill={c.primaryDark} />
      <Path d="M28 58V46a4 4 0 0 1 8 0v12z" fill={c.ink} />
      <Path d="M12 48v-6a3 3 0 0 1 6 0v6z" fill={c.primary} />
      <Path d="M46 48v-6a3 3 0 0 1 6 0v6z" fill={c.primary} />
      <Rect x={2} y={58} width={60} height={2} fill={c.grey} />
    </Svg>
  );
}
