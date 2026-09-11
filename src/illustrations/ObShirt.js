// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObShirtRatio = 80 / 76;

export default function ObShirt({ width = 80, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObShirtRatio;
  return (
    <Svg viewBox="0 0 80 76" width={width} height={h} style={style} {...rest}>
      <Path d="M22 12l12-6c2 4 10 4 12 0l12 6 12 16-12 7v35H22V35l-12-7z" fill={c.ink} />
      <Path d="M34 6c2 4 10 4 12 0" fill="none" stroke={c.ink2} strokeWidth={3} />
      <Rect x={30} y={36} width={6} height={18} rx={2} fill={c.primaryLight} />
      <Rect x={38} y={30} width={6} height={24} rx={2} fill={c.primaryLight} />
      <Rect x={46} y={24} width={6} height={30} rx={2} fill={c.primaryLight} />
    </Svg>
  );
}
