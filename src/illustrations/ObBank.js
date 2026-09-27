// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObBankRatio = 64 / 60;

export default function ObBank({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObBankRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={26} ry={2.5} fill={c.grey} />
      <Path d="M32 6L6 20h52z" fill={c.primary} /><Rect x={10} y={20} width={44} height={4} fill={c.primaryDark} />
      <G fill={c.grey2}><Rect x={13} y={26} width={6} height={18} /><Rect x={24} y={26} width={6} height={18} /><Rect x={35} y={26} width={6} height={18} /><Rect x={46} y={26} width={6} height={18} /></G>
      <Rect x={8} y={44} width={48} height={6} rx={2} fill={c.ink} /><Circle cx={32} cy={14} r={2.5} fill={c.primaryLight} />
    </Svg>
  );
}
