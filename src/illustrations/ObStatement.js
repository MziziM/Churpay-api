// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObStatementRatio = 64 / 60;

export default function ObStatement({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObStatementRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Rect x={10} y={4} width={44} height={54} rx={6} fill={c.white} />
      <Rect x={10} y={4} width={44} height={54} rx={6} fill="none" stroke={c.grey} strokeWidth={2} />
      <Rect x={16} y={11} width={18} height={4} rx={2} fill={c.ink} />
      <Path d="M39 15l6.5-4 6.5 4z" fill={c.ink} />
      <Rect x={40} y={15} width={11} height={2} fill={c.ink} />
      <G fill={c.grey}>
        <Rect x={16} y={24} width={16} height={3} rx={1.5} />
        <Rect x={36} y={24} width={8} height={3} rx={1.5} />
        <Rect x={16} y={31} width={14} height={3} rx={1.5} />
        <Rect x={36} y={31} width={8} height={3} rx={1.5} />
        <Rect x={16} y={38} width={17} height={3} rx={1.5} />
        <Rect x={36} y={38} width={8} height={3} rx={1.5} />
        <Rect x={16} y={45} width={13} height={3} rx={1.5} />
        <Rect x={36} y={45} width={8} height={3} rx={1.5} />
      </G>
      <Circle cx={49} cy={25.5} r={2.2} fill={c.primary} />
      <Circle cx={49} cy={32.5} r={2.2} fill={c.primary} />
      <Circle cx={49} cy={39.5} r={2.2} fill={c.grey} />
      <Circle cx={49} cy={46.5} r={2.2} fill={c.primary} />
      <Rect x={16} y={52} width={32} height={3} rx={1.5} fill={c.ink} />
    </Svg>
  );
}
