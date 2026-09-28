// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObMarimbaRatio = 64 / 60;

export default function ObMarimba({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObMarimbaRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={28} ry={2.5} fill={c.grey} />
      <Path d="M7 38v17M57 38v17" stroke={c.ink} strokeWidth={3} strokeLinecap="round" />
      <G fill={c.ink2}><Rect x={6} y={36} width={4} height={15} rx={1} /><Rect x={13} y={36} width={4} height={14} rx={1} /><Rect x={20} y={36} width={4} height={12} rx={1} /><Rect x={27} y={36} width={4} height={11} rx={1} /><Rect x={34} y={36} width={4} height={10} rx={1} /><Rect x={41} y={36} width={4} height={9} rx={1} /><Rect x={48} y={36} width={4} height={8} rx={1} /><Rect x={55} y={36} width={4} height={7} rx={1} /></G>
      <G fill={c.skin2}><Rect x={5} y={12} width={6} height={26} rx={1.5} /><Rect x={12} y={14} width={6} height={22} rx={1.5} /><Rect x={19} y={15.5} width={6} height={19} rx={1.5} /><Rect x={26} y={17} width={6} height={16} rx={1.5} /><Rect x={33} y={18.5} width={6} height={13} rx={1.5} /><Rect x={40} y={20} width={6} height={10} rx={1.5} /><Rect x={47} y={21} width={6} height={8} rx={1.5} /><Rect x={54} y={22} width={6} height={6} rx={1.5} /></G>
      <Path d="M3 25h58" stroke={c.ink} strokeWidth={1.4} />
      <Path d="M40 2l8 11M52 1l-4 12" stroke={c.skin1} strokeWidth={1.6} strokeLinecap="round" /><Circle cx={40} cy={3} r={2.6} fill={c.primary} /><Circle cx={52} cy={2.4} r={2.6} fill={c.primary} />
    </Svg>
  );
}
