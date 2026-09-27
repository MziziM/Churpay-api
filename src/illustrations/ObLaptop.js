// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObLaptopRatio = 64 / 60;

export default function ObLaptop({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObLaptopRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={26} ry={2.5} fill={c.grey} />
      <Rect x={12} y={8} width={40} height={30} rx={4} fill={c.ink} /><Rect x={16} y={12} width={32} height={22} rx={2} fill={c.sky} />
      <Rect x={20} y={17} width={14} height={3} rx={1.5} fill={c.white} /><Rect x={20} y={23} width={22} height={3} rx={1.5} fill={c.white} /><Rect x={20} y={29} width={9} height={3} rx={1.5} fill={c.primary} />
      <Path d="M6 40h52l4 8H2z" fill={c.ink2} /><Rect x={26} y={42} width={12} height={3} rx={1.5} fill={c.primaryLight} />
    </Svg>
  );
}
