// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObGuitarRatio = 64 / 60;

export default function ObGuitar({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObGuitarRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={18} ry={2.5} fill={c.grey} />
      <Path d="M40 4l6 5-14 20-6-5z" fill={c.ink} />
      <Circle cx={24} cy={38} r={14} fill={c.skin2} /><Circle cx={32} cy={27} r={9} fill={c.skin2} />
      <Circle cx={25} cy={38} r={5} fill={c.skin0} />
      <Rect x={18} y={45} width={14} height={3} rx={1.5} fill={c.ink} />
      <Path d="M30 24l-6 14M32 25l-5 14M34 26l-5 14" stroke={c.grey2} strokeWidth={1} opacity={.9} />
      <Circle cx={47} cy={6} r={2} fill={c.primary} /><Circle cx={43} cy={3} r={2} fill={c.primary} />
    </Svg>
  );
}
