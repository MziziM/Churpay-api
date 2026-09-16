// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObPlateRatio = 64 / 60;

export default function ObPlate({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObPlateRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={42} rx={29} ry={12} fill={c.grey} />
      <Ellipse cx={32} cy={40} rx={29} ry={12} fill={c.white} />
      <Ellipse cx={32} cy={40} rx={22} ry={8.5} fill={c.grey2} />
      <Ellipse cx={24} cy={38} rx={9} ry={6} fill={c.pale} />
      <Ellipse cx={40} cy={41} rx={8} ry={5} fill={c.primary} />
      <Ellipse cx={37} cy={34} rx={6} ry={4} fill={c.primaryDark} />
      <Circle cx={30} cy={45} r={2.5} fill={c.primaryLight} />
      <Rect x={55} y={22} width={4} height={24} rx={2} fill={c.ink2} transform="rotate(18 57 34)" />
    </Svg>
  );
}
