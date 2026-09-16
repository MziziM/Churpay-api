// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObHouseRatio = 64 / 60;

export default function ObHouse({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObHouseRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={26} ry={2.5} fill={c.grey} />
      <Rect x={12} y={26} width={40} height={30} rx={3} fill={c.white} />
      <Rect x={42} y={12} width={6} height={12} rx={1.5} fill={c.ink} />
      <Path d="M5 31L32 8l27 23z" fill={c.primary} />
      <Path d="M8 31h48l-3 4H11z" fill={c.primaryDark} />
      <Rect x={27} y={38} width={10} height={18} rx={3} fill={c.ink} />
      <Circle cx={34.5} cy={47.5} r={1.3} fill={c.primaryLight} />
      <Rect x={15} y={35} width={9} height={9} rx={2} fill={c.sky} />
      <Rect x={40} y={35} width={9} height={9} rx={2} fill={c.sky} />
    </Svg>
  );
}
