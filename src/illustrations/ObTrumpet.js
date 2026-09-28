// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObTrumpetRatio = 64 / 60;

export default function ObTrumpet({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObTrumpetRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={24} ry={2.5} fill={c.grey} />
      <Path d="M14 35v6a4 4 0 0 0 4 4h20a4 4 0 0 0 4-4v-6" fill="none" stroke={c.primaryLight} strokeWidth={4} />
      <Path d="M44 30l13-9v24l-13-9z" fill={c.primaryLight} /><Ellipse cx={57} cy={33} rx={3} ry={12} fill={c.primary} />
      <Rect x={6} y={30} width={40} height={5} rx={2.5} fill={c.primaryLight} />
      <Rect x={2.5} y={30.5} width={5} height={4} rx={1.5} fill={c.primaryDark} />
      <G fill={c.primary}><Rect x={21} y={21} width={4} height={15} /><Rect x={27} y={21} width={4} height={15} /><Rect x={33} y={21} width={4} height={15} /></G>
      <G fill={c.ink}><Rect x={20.5} y={19} width={5} height={3} rx={1} /><Rect x={26.5} y={19} width={5} height={3} rx={1} /><Rect x={32.5} y={19} width={5} height={3} rx={1} /></G>
      <G fill={c.primaryDark}><Circle cx={23} cy={16.5} r={2.2} /><Circle cx={29} cy={16.5} r={2.2} /><Circle cx={35} cy={16.5} r={2.2} /></G>
    </Svg>
  );
}
