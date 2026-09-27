// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObDrumRatio = 64 / 60;

export default function ObDrum({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObDrumRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={24} ry={2.5} fill={c.grey} />
      <Rect x={10} y={22} width={44} height={26} fill={c.primary} />
      <Ellipse cx={32} cy={48} rx={22} ry={7} fill={c.primaryDark} />
      <Ellipse cx={32} cy={22} rx={22} ry={7} fill={c.primaryLight} /><Ellipse cx={32} cy={22} rx={16} ry={4.5} fill={c.pale} />
      <G fill={c.ink}><Rect x={16} y={24} width={3} height={22} rx={1.5} /><Rect x={45} y={24} width={3} height={22} rx={1.5} /></G>
      <Path d="M12 8l16 12M52 8L36 20" stroke={c.skin1} strokeWidth={3} strokeLinecap="round" /><Circle cx={12} cy={8} r={2.5} fill={c.primaryLight} /><Circle cx={52} cy={8} r={2.5} fill={c.primaryLight} />
    </Svg>
  );
}
