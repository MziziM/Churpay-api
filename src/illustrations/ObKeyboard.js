// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObKeyboardRatio = 64 / 60;

export default function ObKeyboard({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObKeyboardRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={26} ry={2.5} fill={c.grey} />
      <Path d="M16 55L48 34M48 55L16 34" stroke={c.ink2} strokeWidth={3} strokeLinecap="round" />
      <Rect x={3} y={20} width={58} height={16} rx={3} fill={c.ink} />
      <Rect x={6} y={27} width={52} height={7} fill={c.white} />
      <Path d="M10.3 27v7M14.6 27v7M18.9 27v7M23.2 27v7M27.5 27v7M31.8 27v7M36.1 27v7M40.4 27v7M44.7 27v7M49 27v7M53.3 27v7" stroke={c.grey} strokeWidth={1} />
      <G fill={c.ink}><Rect x={9} y={27} width={2.6} height={4} /><Rect x={13.3} y={27} width={2.6} height={4} /><Rect x={21.9} y={27} width={2.6} height={4} /><Rect x={26.2} y={27} width={2.6} height={4} /><Rect x={30.5} y={27} width={2.6} height={4} /><Rect x={39.1} y={27} width={2.6} height={4} /><Rect x={43.4} y={27} width={2.6} height={4} /><Rect x={52} y={27} width={2.6} height={4} /></G>
      <Rect x={26} y={22.3} width={12} height={3} rx={1} fill={c.primary} />
      <G fill={c.primaryLight}><Circle cx={9} cy={23.8} r={1.4} /><Circle cx={13} cy={23.8} r={1.4} /><Circle cx={17} cy={23.8} r={1.4} /></G>
      <G fill={c.ink2}><Rect x={44} y={22.6} width={3} height={2.4} rx={.8} /><Rect x={48.5} y={22.6} width={3} height={2.4} rx={.8} /><Rect x={53} y={22.6} width={3} height={2.4} rx={.8} /></G>
    </Svg>
  );
}
