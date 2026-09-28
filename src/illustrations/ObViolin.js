// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObViolinRatio = 64 / 60;

export default function ObViolin({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObViolinRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={20} ry={2.5} fill={c.grey} />
      <G transform="rotate(-20 28 30)">
      <Path d="M28 18c-6 0-10 3-10 8 0 3 2 4 2 6s-3 3-3 7c0 6 5 11 11 11s11-5 11-11c0-4-3-5-3-7s2-3 2-6c0-5-4-8-10-8z" fill={c.skin2} />
      <Path d="M23 34c1 2 1 4 0 6M33 34c-1 2-1 4 0 6" stroke={c.skin0} strokeWidth={1.3} fill="none" strokeLinecap="round" />
      <Rect x={26.4} y={4} width={3.2} height={32} rx={1.5} fill={c.ink} />
      <Circle cx={28} cy={4} r={3} fill={c.skin1} />
      <Rect x={24} y={38} width={8} height={1.8} rx={.9} fill={c.primaryLight} />
      <Path d="M26.2 42h3.6l-.7 7h-2.2z" fill={c.ink} />
      <Path d="M27.3 6v38M28.7 6v38" stroke={c.grey2} strokeWidth={.5} />
      </G>
      <Path d="M40 54L58 10" stroke={c.skin1} strokeWidth={2} strokeLinecap="round" /><Path d="M42.6 52.6L59.4 12" stroke={c.grey2} strokeWidth={.9} /><Rect x={38} y={49} width={4} height={5} rx={1} fill={c.ink} transform="rotate(22 40 51.5)" />
    </Svg>
  );
}
