// From brand/illustrations/churpay-illustrations.svg (symbol ob-checklist), written in the generator's format on
// 2026-11-10: the portal already drew it, the app had no copy, so Purchase showed the stretched fallback picture.
import React from 'react';
import Svg, { Circle, Ellipse, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObChecklistRatio = 64 / 60;

export default function ObChecklist({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObChecklistRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57.5} rx={20} ry={2.2} fill={c.grey} />
      <Rect x={11} y={7} width={42} height={49} rx={6} fill={c.white} />
      <Rect x={11} y={7} width={42} height={49} rx={6} fill="none" stroke={c.grey} strokeWidth={2} />
      <Rect x={22} y={3} width={20} height={9} rx={3} fill={c.ink} />
      <Circle cx={32} cy={6.5} r={1.8} fill={c.primaryLight} />
      <Rect x={17} y={19} width={8} height={8} rx={2} fill={c.primary} />
      <Path d="M18.8 23l2 2 3.2-3.8" fill="none" stroke={c.white} strokeWidth={1.8} strokeLinecap="round" strokeLinejoin="round" />
      <Rect x={29} y={21.5} width={18} height={3} rx={1.5} fill={c.ink} />
      <Rect x={17} y={32} width={8} height={8} rx={2} fill={c.primary} />
      <Path d="M18.8 36l2 2 3.2-3.8" fill="none" stroke={c.white} strokeWidth={1.8} strokeLinecap="round" strokeLinejoin="round" />
      <Rect x={29} y={34.5} width={14} height={3} rx={1.5} fill={c.ink} />
      <Rect x={17} y={45} width={8} height={8} rx={2} fill={c.white} stroke={c.grey} strokeWidth={2} />
      <Rect x={29} y={47.5} width={16} height={3} rx={1.5} fill={c.grey} />
    </Svg>
  );
}
