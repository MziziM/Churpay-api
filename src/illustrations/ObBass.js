// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObBassRatio = 64 / 60;

export default function ObBass({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObBassRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={20} ry={2.5} fill={c.grey} />
      <G transform="translate(32 32) scale(1.16) rotate(38) translate(-32 -30)">
      <Path d="M29 -2h7l.6 11h-8.2z" fill={c.ink} />
      <G fill={c.primaryLight}><Circle cx={27.6} cy={0.5} r={1.4} /><Circle cx={27.6} cy={5} r={1.4} /><Circle cx={37.4} cy={0.5} r={1.4} /><Circle cx={37.4} cy={5} r={1.4} /></G>
      <Rect x={30} y={8} width={5} height={26} fill={c.skin1} />
      <G fill={c.primaryLight}><Circle cx={32.5} cy={15} r={.9} /><Circle cx={32.5} cy={21} r={.9} /><Circle cx={32.5} cy={27} r={.9} /></G>
      <G fill={c.primary}><Circle cx={32.5} cy={45} r={11} /><Ellipse cx={32.5} cy={36} rx={9} ry={7} /><Ellipse cx={25.5} cy={30} rx={3} ry={6} transform="rotate(-18 25.5 30)" /><Ellipse cx={39.5} cy={31} rx={2.6} ry={4.6} transform="rotate(18 39.5 31)" /></G>
      <Path d="M26.5 37c3-2 9-2 12 0l.5 10c-3 3-10 3-13 0z" fill={c.ink} />
      <G fill={c.grey2}><Rect x={27.5} y={39} width={10} height={2.4} rx={1} /><Rect x={27.5} y={44} width={10} height={2.4} rx={1} /></G>
      <Rect x={27} y={50} width={11} height={2.6} rx={1.2} fill={c.primaryDarker} />
      <Path d="M31 1v51M32 1v51M33 1v51M34 1v51" stroke={c.grey2} strokeWidth={.55} />
      </G>
    </Svg>
  );
}
