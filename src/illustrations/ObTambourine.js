// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObTambourineRatio = 64 / 60;

export default function ObTambourine({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObTambourineRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={18} ry={2.5} fill={c.grey} />
      <Circle cx={32} cy={30} r={20} fill={c.primary} /><Circle cx={32} cy={30} r={15} fill={c.pale} />
      <Path d="M22 22a13 13 0 0 1 10-6" stroke={c.white} strokeWidth={2.2} strokeLinecap="round" fill="none" />
      <G fill={c.primaryDark}><Rect x={27.5} y={8} width={9} height={5} rx={1.5} /><Rect x={45} y={20} width={9} height={5} rx={1.5} transform="rotate(72 49.5 22.5)" /><Rect x={37.5} y={42} width={9} height={5} rx={1.5} transform="rotate(144 42 44.5)" /><Rect x={17.5} y={42} width={9} height={5} rx={1.5} transform="rotate(216 22 44.5)" /><Rect x={10} y={20} width={9} height={5} rx={1.5} transform="rotate(288 14.5 22.5)" /></G>
      <G fill={c.primaryLight}><Circle cx={32} cy={10.5} r={3} /><Circle cx={51} cy={24} r={3} /><Circle cx={43.8} cy={46.2} r={3} /><Circle cx={20.2} cy={46.2} r={3} /><Circle cx={13} cy={24} r={3} /></G>
    </Svg>
  );
}
