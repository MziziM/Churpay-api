// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObClothesRatio = 64 / 60;

export default function ObClothes({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObClothesRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={26} ry={2.5} fill={c.grey} />
      <Rect x={10} y={41} width={44} height={14} rx={4} fill={c.ink} />
      <Rect x={14} y={47} width={36} height={2} rx={1} fill={c.ink2} />
      <Rect x={12} y={29} width={40} height={14} rx={4} fill={c.primary} />
      <Rect x={16} y={35} width={32} height={2} rx={1} fill={c.primaryDark} />
      <Rect x={14} y={17} width={36} height={14} rx={4} fill={c.primaryLight} />
      <Rect x={18} y={23} width={28} height={2} rx={1} fill={c.pale} />
      <Rect x={44} y={11} width={9} height={11} rx={2.5} fill={c.white} />
      <Circle cx={48.5} cy={14} r={1.2} fill={c.grey} />
    </Svg>
  );
}
