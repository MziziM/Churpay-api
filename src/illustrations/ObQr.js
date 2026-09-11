// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObQrRatio = 64 / 60;

export default function ObQr({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObQrRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Rect x={14} y={2} width={36} height={58} rx={8} fill={c.ink} />
      <Rect x={18} y={8} width={28} height={44} rx={4} fill={c.white} />
      <Rect x={26} y={4} width={12} height={2} rx={1} fill={c.ink2} />
      <G fill={c.ink}>
        <Rect x={22} y={12} width={8} height={8} />
        <Rect x={34} y={12} width={8} height={8} />
        <Rect x={22} y={24} width={8} height={8} />
        <Rect x={34} y={26} width={3} height={3} />
        <Rect x={39} y={30} width={3} height={3} />
        <Rect x={34} y={34} width={3} height={3} />
      </G>
      <G fill={c.white}>
        <Rect x={24.5} y={14.5} width={3} height={3} />
        <Rect x={36.5} y={14.5} width={3} height={3} />
        <Rect x={24.5} y={26.5} width={3} height={3} />
      </G>
      <Circle cx={50} cy={48} r={10} fill={c.primary} />
      <Path d="M45 48l4 4 7-8" fill="none" stroke={c.white} strokeWidth={2.5} strokeLinecap="round" strokeLinejoin="round" />
    </Svg>
  );
}
