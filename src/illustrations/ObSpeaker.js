// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObSpeakerRatio = 64 / 60;

export default function ObSpeaker({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObSpeakerRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={20} ry={2.5} fill={c.grey} />
      <Rect x={16} y={4} width={32} height={50} rx={5} fill={c.ink} />
      <Circle cx={32} cy={36} r={11} fill={c.ink2} /><Circle cx={32} cy={36} r={8} fill={c.primaryLight} /><Circle cx={32} cy={36} r={3.5} fill={c.primaryDark} />
      <Circle cx={32} cy={15} r={5} fill={c.ink2} /><Circle cx={32} cy={15} r={2.5} fill={c.primary} />
      <Path d="M52 22c3 4 3 10 0 14M56 17c5 6 5 18 0 24" fill="none" stroke={c.primary} strokeWidth={2} strokeLinecap="round" />
    </Svg>
  );
}
