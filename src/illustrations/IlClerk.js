// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const IlClerkRatio = 150 / 104;

export default function IlClerk({ width = 150, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / IlClerkRatio;
  return (
    <Svg viewBox="0 0 150 104" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={76} cy={100} rx={62} ry={4} fill={c.pale} />
      <G transform="translate(46 8)">
        <Circle cx={30} cy={16} r={13} fill={c.skin1} />
        <Path d="M17 14c0-16 26-18 28-4-5-5-9-7-14-5-6-2-11 2-14 9z" fill={c.ink} />
        <Circle cx={26} cy={18} r={1.4} fill={c.ink} />
        <Circle cx={34} cy={18} r={1.4} fill={c.ink} />
        <Path d="M26 23c3 3 6 3 8 0" fill="none" stroke={c.ink} strokeWidth={1.4} strokeLinecap="round" />
        <Path d="M14 32h32v30H14z" fill={c.sky} />
        <Path d="M26 32h8v30h-8z" fill={c.white} />
        <Rect x={4} y={36} width={9} height={24} rx={4.5} fill={c.skin1} transform="rotate(-18 8 36)" />
        <Rect x={47} y={36} width={9} height={24} rx={4.5} fill={c.skin1} transform="rotate(18 52 36)" />
      </G>
      <Rect x={26} y={66} width={98} height={7} rx={3} fill={c.ink} />
      <Rect x={32} y={73} width={7} height={24} fill={c.ink2} />
      <Rect x={111} y={73} width={7} height={24} fill={c.ink2} />
      <Rect x={38} y={54} width={26} height={14} rx={2} fill={c.white} />
      <Rect x={41} y={57} width={16} height={2} rx={1} fill={c.grey} />
      <Rect x={41} y={61} width={12} height={2} rx={1} fill={c.grey} />
      <Rect x={86} y={50} width={26} height={18} rx={3} fill={c.primary} />
      <Rect x={89} y={54} width={20} height={14} rx={2} fill={c.white} />
      <Rect x={93} y={47} width={12} height={5} rx={2.5} fill={c.ink} />
      <Rect x={92} y={58} width={12} height={2} rx={1} fill={c.grey} />
      <Rect x={92} y={62} width={9} height={2} rx={1} fill={c.grey} />
      <Circle cx={106} cy={59} r={2.2} fill={c.primary} />
    </Svg>
  );
}
