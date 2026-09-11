// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObGiftRatio = 64 / 60;

export default function ObGift({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObGiftRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Path d="M10 30h44v22a6 6 0 0 1-6 6H16a6 6 0 0 1-6-6z" fill={c.primary} />
      <Rect x={6} y={20} width={52} height={12} rx={3} fill={c.primaryLight} />
      <Rect x={28} y={20} width={8} height={38} fill={c.ink} />
      <Rect x={6} y={24} width={52} height={4} fill={c.ink} />
      <Path d="M32 20c-8 0-14-6-12-12 4-3 10 4 12 12zm0 0c8 0 14-6 12-12-4-3-10 4-12 12z" fill={c.ink} />
      <Circle cx={32} cy={20} r={3} fill={c.primaryLight} />
    </Svg>
  );
}
