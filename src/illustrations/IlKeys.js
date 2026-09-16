// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const IlKeysRatio = 150 / 104;

export default function IlKeys({ width = 150, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / IlKeysRatio;
  return (
    <Svg viewBox="0 0 150 104" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={76} cy={100} rx={56} ry={4} fill={c.pale} />
      <G transform="translate(46 8)">
        <Circle cx={30} cy={16} r={13} fill={c.skin0} />
        <Path d="M17 14c0-16 26-18 28-4-5-5-9-7-14-5-6-2-11 2-14 9z" fill={c.ink} />
        <Circle cx={26} cy={18} r={1.4} fill={c.ink} />
        <Circle cx={34} cy={18} r={1.4} fill={c.ink} />
        <Path d="M26 23c3 3 6 3 8 0" fill="none" stroke={c.ink} strokeWidth={1.4} strokeLinecap="round" />
        <Path d="M14 32h32v36H14z" fill={c.ink} />
        <Rect x={26} y={32} width={8} height={36} fill={c.ink2} />
        <Rect x={4} y={36} width={9} height={26} rx={4.5} fill={c.skin0} />
        <Rect x={47} y={30} width={9} height={26} rx={4.5} fill={c.skin0} transform="rotate(-40 51 30)" />
        <Rect x={16} y={68} width={12} height={24} fill={c.ink} />
        <Rect x={32} y={68} width={12} height={24} fill={c.ink} />
        <Rect x={14} y={90} width={16} height={4} rx={2} fill={c.ink2} />
        <Rect x={30} y={90} width={16} height={4} rx={2} fill={c.ink2} />
      </G>
      <G transform="translate(104 12) rotate(35)">
        <Circle cx={0} cy={0} r={11} fill={c.primaryLight} />
        <Circle cx={0} cy={0} r={4.5} fill={c.pale2} />
        <Rect x={9} y={-3.5} width={34} height={7} rx={3} fill={c.primaryLight} />
        <Rect x={32} y={2} width={5} height={8} rx={1.5} fill={c.primaryLight} />
        <Rect x={40} y={2} width={5} height={10} rx={1.5} fill={c.primaryLight} />
      </G>
    </Svg>
  );
}
