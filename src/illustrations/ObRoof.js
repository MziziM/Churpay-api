// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObRoofRatio = 80 / 76;

export default function ObRoof({ width = 80, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObRoofRatio;
  return (
    <Svg viewBox="0 0 80 76" width={width} height={h} style={style} {...rest}>
      <Path d="M6 62L40 18l34 44z" fill="none" stroke={c.primaryDark} strokeWidth={5} strokeLinejoin="round" />
      <Path d="M40 18v44M23 40l17 22M57 40L40 62" stroke={c.primary} strokeWidth={4} />
      <Rect x={2} y={62} width={76} height={8} rx={3} fill={c.ink} />
      <Rect x={30} y={8} width={20} height={6} rx={3} fill={c.primaryLight} />
    </Svg>
  );
}
