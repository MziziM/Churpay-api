// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const IlNotesRatio = 150 / 104;

export default function IlNotes({ width = 150, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / IlNotesRatio;
  return (
    <Svg viewBox="0 0 150 104" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={76} cy={100} rx={56} ry={4} fill={c.pale} />
      <G transform="translate(46 8)">
        <Circle cx={30} cy={16} r={13} fill={c.skin0} />
        <Path d="M17 14c0-16 26-18 28-4-5-5-9-7-14-5-6-2-11 2-14 9z" fill={c.ink} />
        <Circle cx={26} cy={18} r={1.4} fill={c.ink} />
        <Circle cx={34} cy={18} r={1.4} fill={c.ink} />
        <Path d="M26 23c3 3 6 3 8 0" fill="none" stroke={c.ink} strokeWidth={1.4} strokeLinecap="round" />
        <Path d="M14 32h32v36H14z" fill={c.sky} />
        <Rect x={4} y={36} width={9} height={22} rx={4.5} fill={c.skin0} transform="rotate(-30 8 36)" />
        <Rect x={47} y={36} width={9} height={22} rx={4.5} fill={c.skin0} transform="rotate(30 52 36)" />
        <Rect x={6} y={46} width={48} height={26} rx={3} fill={c.ink} />
        <Rect x={10} y={49} width={20} height={20} rx={1.5} fill={c.white} />
        <Rect x={31} y={49} width={19} height={20} rx={1.5} fill={c.white} />
        <Rect x={13} y={53} width={13} height={2} rx={1} fill={c.grey} />
        <Rect x={13} y={57} width={10} height={2} rx={1} fill={c.grey} />
        <Rect x={13} y={61} width={12} height={2} rx={1} fill={c.grey} />
        <Rect x={34} y={53} width={12} height={2} rx={1} fill={c.grey} />
        <Rect x={34} y={57} width={8} height={2} rx={1} fill={c.primary} />
        <Rect x={44} y={40} width={4} height={18} rx={2} fill={c.primary} transform="rotate(30 46 49)" />
        <Rect x={16} y={72} width={12} height={20} fill={c.ink} />
        <Rect x={32} y={72} width={12} height={20} fill={c.ink} />
        <Rect x={14} y={90} width={16} height={4} rx={2} fill={c.ink2} />
        <Rect x={30} y={90} width={16} height={4} rx={2} fill={c.ink2} />
      </G>
    </Svg>
  );
}
