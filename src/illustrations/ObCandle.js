// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObCandleRatio = 64 / 60;

export default function ObCandle({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObCandleRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={55} rx={18} ry={4} fill={c.ink} />
      <Rect x={24} y={22} width={16} height={31} rx={3} fill={c.grey2} />
      <Rect x={24} y={25} width={4} height={9} rx={2} fill={c.white} />
      <Ellipse cx={32} cy={22} rx={8} ry={2.6} fill={c.white} />
      <Rect x={31} y={14} width={2} height={8} fill={c.ink} />
      <Path d="M32 3c5 6 6.5 10.5 3.5 13.5-2 2-5 2-7 0-3-3-1.5-7.5 3.5-13.5z" fill={c.primaryLight} />
      <Path d="M32 8.5c2 3 3 5.2 1.6 6.8-1 1-2.2 1-3.2 0-1.4-1.6-.4-3.8 1.6-6.8z" fill={c.primary} />
    </Svg>
  );
}
