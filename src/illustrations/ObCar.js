// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObCarRatio = 64 / 60;

export default function ObCar({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObCarRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={28} ry={2.5} fill={c.grey} />
      <G transform="translate(0 2)">
        <Path d="M13 29l7-12c1-2 3-3 5-3h14c2 0 4 1 5 3l8 12z" fill={c.primary} />
        <Path d="M18 29l5-10c.6-1.2 1.6-1.8 2.8-1.8H31V29z" fill={c.sky} />
        <Path d="M34 17.2h4.6c1.2 0 2.3.7 2.9 1.8L47 29H34z" fill={c.sky} />
        <Rect x={4} y={27} width={56} height={17} rx={6} fill={c.primary} />
        <Rect x={4} y={36} width={56} height={4} fill={c.primaryDark} />
        <Rect x={32} y={29} width={1.6} height={12} fill={c.primaryDark} />
        <Rect x={25} y={31} width={4} height={1.6} rx={.8} fill={c.pale} /><Rect x={37} y={31} width={4} height={1.6} rx={.8} fill={c.pale} />
        <Circle cx={17} cy={45} r={6} fill={c.ink} /><Circle cx={17} cy={45} r={2.5} fill={c.grey} /><Circle cx={47} cy={45} r={6} fill={c.ink} /><Circle cx={47} cy={45} r={2.5} fill={c.grey} />
        <Rect x={55} y={30} width={5} height={3} rx={1.5} fill={c.primaryLight} /><Rect x={4} y={30} width={4} height={3} rx={1.5} fill={c.primaryDark} />
      </G>
    </Svg>
  );
}
