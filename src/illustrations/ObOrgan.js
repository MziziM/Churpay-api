// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObOrganRatio = 64 / 60;

export default function ObOrgan({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObOrganRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={26} ry={2.5} fill={c.grey} />
      <G fill={c.primaryLight}><Rect x={8} y={22} width={5} height={12} rx={2.5} /><Rect x={14} y={16} width={5} height={18} rx={2.5} /><Rect x={20} y={11} width={5} height={23} rx={2.5} /><Rect x={26} y={6} width={5} height={28} rx={2.5} /><Rect x={33} y={6} width={5} height={28} rx={2.5} /><Rect x={39} y={11} width={5} height={23} rx={2.5} /><Rect x={45} y={16} width={5} height={18} rx={2.5} /><Rect x={51} y={22} width={5} height={12} rx={2.5} /></G>
      <G fill={c.primaryDark}><Rect x={9} y={28} width={3} height={2} rx={1} /><Rect x={15} y={25} width={3} height={2} rx={1} /><Rect x={21} y={22} width={3} height={2} rx={1} /><Rect x={27} y={19} width={3} height={2} rx={1} /><Rect x={34} y={19} width={3} height={2} rx={1} /><Rect x={40} y={22} width={3} height={2} rx={1} /><Rect x={46} y={25} width={3} height={2} rx={1} /><Rect x={52} y={28} width={3} height={2} rx={1} /></G>
      <Rect x={4} y={32} width={56} height={23} rx={3} fill={c.skin1} />
      <Rect x={10} y={37} width={44} height={5} fill={c.white} /><Rect x={10} y={44} width={44} height={5} fill={c.white} />
      <G fill={c.ink}><Rect x={13} y={37} width={2.4} height={3} /><Rect x={18} y={37} width={2.4} height={3} /><Rect x={26} y={37} width={2.4} height={3} /><Rect x={31} y={37} width={2.4} height={3} /><Rect x={36} y={37} width={2.4} height={3} /><Rect x={44} y={37} width={2.4} height={3} /><Rect x={49} y={37} width={2.4} height={3} /><Rect x={13} y={44} width={2.4} height={3} /><Rect x={18} y={44} width={2.4} height={3} /><Rect x={26} y={44} width={2.4} height={3} /><Rect x={31} y={44} width={2.4} height={3} /><Rect x={36} y={44} width={2.4} height={3} /><Rect x={44} y={44} width={2.4} height={3} /><Rect x={49} y={44} width={2.4} height={3} /></G>
      <G fill={c.primary}><Circle cx={7} cy={39} r={1.5} /><Circle cx={7} cy={45} r={1.5} /><Circle cx={57} cy={39} r={1.5} /><Circle cx={57} cy={45} r={1.5} /></G>
    </Svg>
  );
}
