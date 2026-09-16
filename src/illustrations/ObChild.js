// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObChildRatio = 64 / 60;

export default function ObChild({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObChildRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={30} cy={57} rx={24} ry={2.5} fill={c.grey} />
      <Path d="M14 56c0-13 6-19 14-19s14 6 14 19z" fill={c.primaryLight} />
      <Circle cx={28} cy={19} r={11} fill={c.skin2} />
      <Circle cx={17} cy={14} r={4.5} fill={c.ink} />
      <Circle cx={39} cy={14} r={4.5} fill={c.ink} />
      <Path d="M17 17c0-12 22-14 22-2-4-4-14-5-22 2z" fill={c.ink} />
      <Circle cx={50} cy={49} r={7.5} fill={c.primary} />
      <Rect x={42.5} y={47.5} width={15} height={3} fill={c.pale} />
    </Svg>
  );
}
