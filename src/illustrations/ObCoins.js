// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Ellipse, Rect, Text } from 'react-native-svg';
import { usePalette } from './palette';

export const ObCoinsRatio = 64 / 60;

export default function ObCoins({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObCoinsRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={34} cy={50} rx={22} ry={7} fill={c.primaryDarker} />
      <Rect x={12} y={42} width={44} height={8} fill={c.primaryDark} />
      <Ellipse cx={34} cy={42} rx={22} ry={7} fill={c.primary} />
      <Ellipse cx={30} cy={38} rx={22} ry={7} fill={c.primaryDarker} />
      <Rect x={8} y={30} width={44} height={8} fill={c.primaryDark} />
      <Ellipse cx={30} cy={30} rx={22} ry={7} fill={c.primary} />
      <Ellipse cx={34} cy={26} rx={22} ry={7} fill={c.primaryDarker} />
      <Rect x={12} y={18} width={44} height={8} fill={c.primaryDark} />
      <Ellipse cx={34} cy={18} rx={22} ry={7} fill={c.primaryLight} />
      <Ellipse cx={34} cy={18} rx={14} ry={4.5} fill="none" stroke={c.white} strokeWidth={1.5} opacity={.8} />
      <Text x={34} y={21} textAnchor="middle" fontSize={8} fontWeight={700} fill={c.white}>R</Text>
    </Svg>
  );
}
