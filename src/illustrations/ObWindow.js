// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObWindowRatio = 64 / 60;

export default function ObWindow({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObWindowRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Rect x={6} y={53} width={52} height={4.5} rx={2.25} fill={c.ink2} />
      <Rect x={10} y={5} width={44} height={50} rx={4} fill={c.ink} />
      <Rect x={14} y={9} width={17} height={20} rx={2} fill={c.sky} />
      <Rect x={33} y={9} width={17} height={20} rx={2} fill={c.sky} />
      <Rect x={14} y={31} width={17} height={20} rx={2} fill={c.sky} />
      <Rect x={33} y={31} width={17} height={20} rx={2} fill={c.sky} />
      <Path d="M36 11l6 7-3 4 5 6" fill="none" stroke={c.white} strokeWidth={1.7} strokeLinecap="round" strokeLinejoin="round" />
      <Path d="M42 18l5-2" fill="none" stroke={c.white} strokeWidth={1.4} strokeLinecap="round" />
    </Svg>
  );
}
