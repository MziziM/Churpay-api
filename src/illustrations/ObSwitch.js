// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObSwitchRatio = 64 / 60;

export default function ObSwitch({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObSwitchRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={56.5} rx={20} ry={2.5} fill={c.grey} />
      <Path d="M12 11h26V3l20 14-20 14v-8H12a6 6 0 0 1 0-12z" fill={c.primary} />
      <Rect x={12} y={13.5} width={22} height={2.6} rx={1.3} fill={c.primaryLight} />
      <Path d="M52 33H26v-8L6 39l20 14v-8h26a6 6 0 0 0 0-12z" fill={c.ink} />
      <Rect x={30} y={35.5} width={20} height={2.6} rx={1.3} fill={c.ink2} />
    </Svg>
  );
}
