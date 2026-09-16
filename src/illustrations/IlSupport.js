// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const IlSupportRatio = 150 / 104;

export default function IlSupport({ width = 150, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / IlSupportRatio;
  return (
    <Svg viewBox="0 0 150 104" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={76} cy={100} rx={56} ry={4} fill={c.pale} />
      <G transform="translate(46 8)">
        <Circle cx={30} cy={16} r={13} fill={c.skin2} />
        <Path d="M17 14c0-16 26-18 28-4-5-5-9-7-14-5-6-2-11 2-14 9z" fill={c.ink} />
        <Path d="M16 15c0-10 6-17 14-17s14 7 14 17" fill="none" stroke={c.ink2} strokeWidth={3} strokeLinecap="round" />
        <Rect x={12} y={12} width={6} height={10} rx={3} fill={c.ink2} />
        <Rect x={42} y={12} width={6} height={10} rx={3} fill={c.ink2} />
        <Path d="M18 22c-2 5 1 9 7 9" fill="none" stroke={c.ink2} strokeWidth={2} strokeLinecap="round" />
        <Circle cx={26} cy={31} r={2} fill={c.primary} />
        <Circle cx={26} cy={18} r={1.4} fill={c.ink} />
        <Circle cx={34} cy={18} r={1.4} fill={c.ink} />
        <Path d="M26 23c3 3 6 3 8 0" fill="none" stroke={c.ink} strokeWidth={1.4} strokeLinecap="round" />
        <Path d="M14 32h32v36H14z" fill={c.primary} />
        <Rect x={4} y={36} width={9} height={22} rx={4.5} fill={c.skin2} transform="rotate(-25 8 36)" />
        <Rect x={47} y={36} width={9} height={22} rx={4.5} fill={c.skin2} transform="rotate(25 52 36)" />
        <Rect x={6} y={50} width={48} height={20} rx={3} fill={c.ink} />
        <Rect x={10} y={53} width={40} height={14} rx={1.5} fill={c.sky} />
        <Rect x={2} y={70} width={56} height={4} rx={2} fill={c.ink2} />
        <Rect x={16} y={74} width={12} height={18} fill={c.ink} />
        <Rect x={32} y={74} width={12} height={18} fill={c.ink} />
        <Rect x={14} y={90} width={16} height={4} rx={2} fill={c.ink2} />
        <Rect x={30} y={90} width={16} height={4} rx={2} fill={c.ink2} />
      </G>
    </Svg>
  );
}
