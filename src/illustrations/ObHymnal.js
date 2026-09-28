// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObHymnalRatio = 64 / 60;

export default function ObHymnal({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObHymnalRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={26} ry={2.5} fill={c.grey} />
      <Path d="M4 24l28 6 28-6v27l-28 6-28-6z" fill={c.primaryDark} />
      <Path d="M7 21l25 6v27L7 48z" fill={c.white} /><Path d="M57 21l-25 6v27l25-6z" fill={c.pale2} />
      <Path d="M10 28l19 4.5M10 32l19 4.5M10 36l19 4.5M10 40l19 4.5" stroke={c.grey} strokeWidth={1} />
      <G fill={c.ink}><Ellipse cx={14} cy={33} rx={2} ry={1.5} /><Ellipse cx={20} cy={36.5} rx={2} ry={1.5} /><Ellipse cx={25} cy={36} rx={2} ry={1.5} /><Rect x={15.4} y={25.5} width={1} height={7.5} /><Rect x={21.4} y={29} width={1} height={7.5} /><Rect x={26.4} y={28.5} width={1} height={7.5} /></G>
      <Path d="M35 31l19-4.5M35 35l19-4.5M35 39l19-4.5M35 43l13-3" stroke={c.road} strokeWidth={1.6} strokeLinecap="round" />
      <G fill={c.primary}><Ellipse cx={41} cy={12} rx={2.6} ry={2} /><Ellipse cx={50} cy={10} rx={2.6} ry={2} /><Rect x={42.6} y={3} width={1.2} height={9} /><Rect x={51.6} y={1} width={1.2} height={9} /><Path d="M42.6 3l10.2-2v2.6l-10.2 2z" /></G>
    </Svg>
  );
}
