// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const IlGrowthRatio = 150 / 104;

export default function IlGrowth({ width = 150, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / IlGrowthRatio;
  return (
    <Svg viewBox="0 0 150 104" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={80} cy={100} rx={62} ry={4} fill={c.pale} />
      <G transform="translate(78 14)">
        <Rect x={0} y={0} width={64} height={56} rx={4} fill={c.white} />
        <Rect x={0} y={0} width={64} height={56} rx={4} fill="none" stroke={c.grey} strokeWidth={2} />
        <Rect x={8} y={38} width={9} height={12} rx={2} fill={c.primaryLight} />
        <Rect x={21} y={30} width={9} height={20} rx={2} fill={c.primaryLight} />
        <Rect x={34} y={20} width={9} height={30} rx={2} fill={c.primary} />
        <Rect x={47} y={10} width={9} height={40} rx={2} fill={c.primary} />
        <Rect x={28} y={56} width={8} height={30} fill={c.ink2} />
        <Rect x={18} y={84} width={28} height={4} rx={2} fill={c.ink} />
      </G>
      <G transform="translate(14 8)">
        <Circle cx={30} cy={16} r={13} fill={c.skin1} />
        <Path d="M17 14c0-16 26-18 28-4-5-5-9-7-14-5-6-2-11 2-14 9z" fill={c.ink} />
        <Circle cx={26} cy={18} r={1.4} fill={c.ink} />
        <Circle cx={34} cy={18} r={1.4} fill={c.ink} />
        <Path d="M26 23c3 3 6 3 8 0" fill="none" stroke={c.ink} strokeWidth={1.4} strokeLinecap="round" />
        <Path d="M14 32h32v36H14z" fill={c.grey2} />
        <Rect x={18} y={34} width={24} height={6} fill={c.primary} />
        <Rect x={4} y={36} width={9} height={26} rx={4.5} fill={c.skin1} />
        <Rect x={46} y={30} width={9} height={30} rx={4.5} fill={c.skin1} transform="rotate(-70 50 34)" />
        <Rect x={16} y={68} width={12} height={24} fill={c.ink} />
        <Rect x={32} y={68} width={12} height={24} fill={c.ink} />
        <Rect x={14} y={90} width={16} height={4} rx={2} fill={c.ink2} />
        <Rect x={30} y={90} width={16} height={4} rx={2} fill={c.ink2} />
      </G>
    </Svg>
  );
}
