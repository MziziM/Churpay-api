// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObEguitarRatio = 64 / 60;

export default function ObEguitar({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObEguitarRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={20} ry={2.5} fill={c.grey} />
      <Path d="M43 48c6 1 9 4 8 7" fill="none" stroke={c.ink} strokeWidth={1.6} strokeLinecap="round" />
      <G transform="translate(32 33) scale(1.14) rotate(-36) translate(-32 -32)">
      <Path d="M29.5 3h6.5l.4 9h-7.3z" fill={c.ink} />
      <G fill={c.primaryLight}><Circle cx={28.3} cy={5} r={1.2} /><Circle cx={28.3} cy={8.5} r={1.2} /><Circle cx={37.2} cy={5} r={1.2} /><Circle cx={37.2} cy={8.5} r={1.2} /></G>
      <Rect x={30.4} y={11} width={4.4} height={22} fill={c.skin2} />
      <G fill={c.primaryDark}><Circle cx={32.6} cy={46} r={11} /><Ellipse cx={32.6} cy={37} rx={9} ry={7} /><Ellipse cx={25.6} cy={31} rx={3} ry={6} transform="rotate(-18 25.6 31)" /><Ellipse cx={39.6} cy={32} rx={2.6} ry={4.6} transform="rotate(18 39.6 32)" /></G>
      <Path d="M27 38c3-2 8-2 11 0l2 12c-4 3-11 3-15 0z" fill={c.pale} />
      <G fill={c.ink}><Rect x={28} y={39} width={9} height={2} rx={1} /><Rect x={28} y={43} width={9} height={2} rx={1} /><Rect x={28} y={47} width={9} height={2} rx={1} /></G>
      <Circle cx={40} cy={50} r={1.6} fill={c.primaryLight} /><Circle cx={37.5} cy={53.5} r={1.6} fill={c.primaryLight} />
      <Path d="M30.9 4v48M31.6 4v48M32.3 4v48M33 4v48M33.7 4v48M34.4 4v48" stroke={c.white} strokeWidth={.4} />
      </G>
    </Svg>
  );
}
