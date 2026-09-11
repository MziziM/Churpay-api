// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObTentRatio = 80 / 76;

export default function ObTent({ width = 80, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObTentRatio;
  return (
    <Svg viewBox="0 0 80 76" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={40} cy={70} rx={34} ry={4} fill={c.pale} />
      <Path d="M6 68L40 14l34 54z" fill={c.primary} />
      <Path d="M40 14L6 68h18l16-30z" fill={c.primaryDark} opacity={.6} />
      <Path d="M26 68l14-28 14 28z" fill={c.pale2} />
      <Rect x={39} y={6} width={2} height={10} fill={c.ink} />
      <Path d="M41 6l9 3-9 3z" fill={c.primaryLight} />
      <Path d="M4 68l-3 4M76 68l3 4" stroke={c.ink} strokeWidth={2} strokeLinecap="round" />
    </Svg>
  );
}
