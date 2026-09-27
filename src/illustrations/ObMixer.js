// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObMixerRatio = 64 / 60;

export default function ObMixer({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObMixerRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={24} ry={2.5} fill={c.grey} />
      <Rect x={6} y={10} width={52} height={42} rx={5} fill={c.ink} />
      <G fill={c.ink2}><Rect x={13} y={24} width={3} height={22} rx={1.5} /><Rect x={22} y={24} width={3} height={22} rx={1.5} /><Rect x={31} y={24} width={3} height={22} rx={1.5} /><Rect x={40} y={24} width={3} height={22} rx={1.5} /><Rect x={49} y={24} width={3} height={22} rx={1.5} /></G>
      <G fill={c.primary}><Rect x={11} y={34} width={7} height={4} rx={1} /><Rect x={20} y={28} width={7} height={4} rx={1} /><Rect x={29} y={38} width={7} height={4} rx={1} /><Rect x={38} y={30} width={7} height={4} rx={1} /><Rect x={47} y={36} width={7} height={4} rx={1} /></G>
      <G fill={c.primaryLight}><Circle cx={14.5} cy={17} r={2.6} /><Circle cx={23.5} cy={17} r={2.6} /><Circle cx={32.5} cy={17} r={2.6} /><Circle cx={41.5} cy={17} r={2.6} /><Circle cx={50.5} cy={17} r={2.6} /></G>
    </Svg>
  );
}
