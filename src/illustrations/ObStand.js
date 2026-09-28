// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObStandRatio = 64 / 60;

export default function ObStand({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObStandRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={16} ry={2.5} fill={c.grey} />
      <Path d="M32 36v15M32 50l-10 6M32 50l10 6" stroke={c.ink} strokeWidth={2.6} strokeLinecap="round" />
      <Path d="M11 6h42l-3 30H14z" fill={c.ink2} />
      <Rect x={16} y={8} width={32} height={24} rx={1} fill={c.white} />
      <Path d="M19 13h26M19 16h26M19 22h26M19 25h26" stroke={c.grey} strokeWidth={1} />
      <G fill={c.ink}><Ellipse cx={23} cy={15} rx={1.7} ry={1.3} /><Ellipse cx={30} cy={13.5} rx={1.7} ry={1.3} /><Ellipse cx={37} cy={24} rx={1.7} ry={1.3} /><Rect x={24.2} y={9} width={.9} height={6} /><Rect x={31.2} y={7.5} width={.9} height={6} /><Rect x={38.2} y={18} width={.9} height={6} /></G>
      <Rect x={21} y={27.5} width={10} height={1.6} rx={.8} fill={c.primary} />
      <Rect x={11} y={34} width={42} height={3.4} rx={1.7} fill={c.ink} />
    </Svg>
  );
}
