// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObDjembeRatio = 64 / 60;

export default function ObDjembe({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObDjembeRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={16} ry={2.5} fill={c.grey} />
      <Path d="M26 31h12l4 23H22z" fill={c.skin2} />
      <Path d="M16 13h32c0 10-8 14-10 19H26c-2-5-10-9-10-19z" fill={c.skin1} />
      <Path d="M20 16.5L26.5 31M26 17.6L29.6 31M32 18V31M38 17.6L34.4 31M44 16.5L37.5 31" stroke={c.primaryLight} strokeWidth={1.3} />
      <Rect x={24} y={30} width={16} height={3} rx={1.5} fill={c.primary} />
      <Path d="M23.3 45h17.4" stroke={c.primary} strokeWidth={3} /><Path d="M23 50h18" stroke={c.skin0} strokeWidth={1.4} />
      <Ellipse cx={32} cy={13} rx={16} ry={4} fill={c.pale} />
      <Path d="M16 13c0 2.2 7 4 16 4s16-1.8 16-4" stroke={c.skin0} strokeWidth={2} fill="none" />
    </Svg>
  );
}
