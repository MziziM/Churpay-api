// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObDrumkitRatio = 64 / 60;

export default function ObDrumkit({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObDrumkitRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={28} ry={2.5} fill={c.grey} />
      <Path d="M9 17v38M55 13v42" stroke={c.ink2} strokeWidth={1.8} strokeLinecap="round" />
      <Ellipse cx={9} cy={17} rx={8} ry={2} fill={c.primaryLight} /><Ellipse cx={55} cy={13} rx={8.5} ry={2.2} fill={c.primaryLight} />
      <Rect x={4} y={36} width={13} height={9} fill={c.primaryDark} /><Ellipse cx={10.5} cy={36} rx={6.5} ry={2} fill={c.pale} />
      <Rect x={18} y={21} width={12} height={9} rx={1} fill={c.primary} /><Ellipse cx={24} cy={21} rx={6} ry={2} fill={c.pale} />
      <Rect x={34} y={21} width={12} height={9} rx={1} fill={c.primary} /><Ellipse cx={40} cy={21} rx={6} ry={2} fill={c.pale} />
      <Circle cx={32} cy={41} r={14} fill={c.primary} /><Circle cx={32} cy={41} r={10.5} fill={c.pale} /><Circle cx={32} cy={41} r={4} fill={c.primaryLight} />
      <Path d="M22 53l-3 3M42 53l3 3" stroke={c.ink} strokeWidth={2.4} strokeLinecap="round" />
    </Svg>
  );
}
