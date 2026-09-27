// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObPianoRatio = 64 / 60;

export default function ObPiano({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObPianoRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={26} ry={2.5} fill={c.grey} />
      <Rect x={4} y={14} width={56} height={34} rx={4} fill={c.ink} />
      <Rect x={8} y={24} width={48} height={20} rx={2} fill={c.white} />
      <G stroke={c.grey} strokeWidth={1.2}><Path d="M15 24v20M22 24v20M29 24v20M36 24v20M43 24v20M50 24v20" /></G>
      <G fill={c.ink}><Rect x={12.5} y={24} width={4} height={12} /><Rect x={19.5} y={24} width={4} height={12} /><Rect x={33.5} y={24} width={4} height={12} /><Rect x={40.5} y={24} width={4} height={12} /><Rect x={47.5} y={24} width={4} height={12} /></G>
      <Rect x={8} y={17} width={20} height={3} rx={1.5} fill={c.primary} /><Circle cx={50} cy={18.5} r={2} fill={c.primaryLight} /><Circle cx={44} cy={18.5} r={2} fill={c.primaryLight} />
    </Svg>
  );
}
