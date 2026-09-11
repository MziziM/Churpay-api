// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObMoreRatio = 64 / 60;

export default function ObMore({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObMoreRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Rect x={8} y={8} width={20} height={20} rx={7} fill={c.primary} />
      <Rect x={36} y={8} width={20} height={20} rx={7} fill={c.ink} />
      <Rect x={8} y={34} width={20} height={20} rx={7} fill={c.pale} />
      <Rect x={36} y={34} width={20} height={20} rx={7} fill={c.primaryLight} />
      <Circle cx={18} cy={18} r={3} fill={c.white} />
      <Circle cx={46} cy={18} r={3} fill={c.white} />
      <Circle cx={18} cy={44} r={3} fill={c.primaryDark} />
      <Circle cx={46} cy={44} r={3} fill={c.white} />
    </Svg>
  );
}
