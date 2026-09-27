// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObBusRatio = 64 / 60;

export default function ObBus({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObBusRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={28} ry={2.5} fill={c.grey} />
      <Rect x={4} y={12} width={56} height={34} rx={6} fill={c.primary} />
      <G fill={c.sky}><Rect x={9} y={17} width={11} height={12} rx={2} /><Rect x={24} y={17} width={11} height={12} rx={2} /><Rect x={39} y={17} width={11} height={12} rx={2} /></G>
      <Rect x={53} y={17} width={4} height={12} rx={1} fill={c.pale} />
      <Rect x={4} y={34} width={56} height={4} fill={c.primaryDark} />
      <Circle cx={17} cy={47} r={6} fill={c.ink} /><Circle cx={17} cy={47} r={2.5} fill={c.grey} /><Circle cx={47} cy={47} r={6} fill={c.ink} /><Circle cx={47} cy={47} r={2.5} fill={c.grey} />
      <Rect x={6} y={40} width={6} height={3} rx={1.5} fill={c.primaryLight} /><Rect x={52} y={40} width={6} height={3} rx={1.5} fill={c.primaryLight} />
    </Svg>
  );
}
