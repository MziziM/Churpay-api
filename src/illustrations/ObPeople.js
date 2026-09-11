// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Path } from 'react-native-svg';
import { usePalette } from './palette';

export const ObPeopleRatio = 64 / 60;

export default function ObPeople({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObPeopleRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Circle cx={32} cy={16} r={10} fill={c.skin0} />
      <Path d="M22 14c0-10 20-12 20-2-3-3-13-4-20 2z" fill={c.ink} />
      <Path d="M14 58c0-14 8-20 18-20s18 6 18 20z" fill={c.primary} />
      <Circle cx={12} cy={22} r={8} fill={c.skin2} />
      <Path d="M4 20c0-8 16-9 16-1-3-2-10-3-16 1z" fill={c.ink} />
      <Path d="M0 58c0-12 5-18 12-18 4 0 7 2 9 5-5 4-7 8-7 13z" fill={c.ink} />
      <Circle cx={52} cy={22} r={8} fill={c.skin1} />
      <Path d="M44 20c0-8 16-9 16-1-3-2-10-3-16 1z" fill={c.ink} />
      <Path d="M64 58c0-12-5-18-12-18-4 0-7 2-9 5 5 4 7 8 7 13z" fill={c.primaryLight} />
    </Svg>
  );
}
