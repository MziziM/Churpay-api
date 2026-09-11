// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const IlCamperRatio = 150 / 104;

export default function IlCamper({ width = 150, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / IlCamperRatio;
  return (
    <Svg viewBox="0 0 150 104" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={82} cy={100} rx={62} ry={4} fill={c.pale} />
      <Path d="M62 98l44-64 44 64z" fill={c.primary} />
      <Path d="M106 34l-44 64h22l22-42z" fill={c.primaryDark} opacity={.6} />
      <Path d="M92 98l14-28 14 28z" fill={c.pale2} />
      <Rect x={105} y={26} width={2} height={10} fill={c.ink} />
      <Path d="M107 26l10 3-10 3z" fill={c.primaryLight} />
      <G transform="translate(14 22)">
        <Circle cx={20} cy={14} r={12} fill={c.skin0} />
        <Path d="M8 12c0-14 24-16 26-4-4-4-8-6-13-4-6-2-10 2-13 8z" fill={c.ink} />
        <Circle cx={16} cy={16} r={1.4} fill={c.ink} />
        <Circle cx={24} cy={16} r={1.4} fill={c.ink} />
        <Path d="M17 21c2 2 4 2 6 0" fill="none" stroke={c.ink} strokeWidth={1.4} strokeLinecap="round" />
        <Path d="M8 28h24v34H8z" fill={c.primary} />
        <Rect x={2} y={26} width={10} height={26} rx={4} fill={c.ink} />
        <Path d="M30 30l12 8-4 6-10-6z" fill={c.primary} />
        <Rect x={38} y={30} width={8} height={12} rx={2} fill={c.ink} />
        <Rect x={40} y={32} width={4} height={7} fill={c.pale2} />
        <Rect x={9} y={62} width={9} height={20} fill={c.ink2} />
        <Rect x={22} y={62} width={9} height={20} fill={c.ink2} />
        <Rect x={7} y={80} width={12} height={4} rx={2} fill={c.ink} />
        <Rect x={21} y={80} width={12} height={4} rx={2} fill={c.ink} />
      </G>
    </Svg>
  );
}
