// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObCameraRatio = 64 / 60;

export default function ObCamera({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObCameraRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={22} ry={2.5} fill={c.grey} />
      <Rect x={8} y={16} width={48} height={32} rx={5} fill={c.ink} />
      <Rect x={22} y={10} width={20} height={8} rx={2} fill={c.ink2} />
      <Circle cx={32} cy={32} r={11} fill={c.ink2} /><Circle cx={32} cy={32} r={8} fill={c.sky} /><Circle cx={32} cy={32} r={4} fill={c.ink} /><Circle cx={35} cy={29} r={1.6} fill={c.white} />
      <Rect x={46} y={21} width={6} height={4} rx={1} fill={c.primary} /><Circle cx={14} cy={23} r={2.5} fill={c.primaryLight} />
    </Svg>
  );
}
