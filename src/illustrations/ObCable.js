// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObCableRatio = 64 / 60;

export default function ObCable({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObCableRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={22} ry={2.5} fill={c.grey} />
      <Circle cx={32} cy={32} r={17} fill="none" stroke={c.ink} strokeWidth={5} />
      <Circle cx={32} cy={32} r={10} fill="none" stroke={c.ink} strokeWidth={5} />
      <Path d="M32 15V6" stroke={c.ink} strokeWidth={5} strokeLinecap="round" />
      <Rect x={26} y={2} width={12} height={9} rx={2} fill={c.primary} /><Rect x={29} y={0} width={6} height={4} rx={1} fill={c.ink2} />
      <Path d="M47 42l9 7" stroke={c.ink} strokeWidth={5} strokeLinecap="round" />
      <Rect x={52} y={44} width={11} height={9} rx={2} transform="rotate(38 57 48)" fill={c.primaryLight} />
    </Svg>
  );
}
