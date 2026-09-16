// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const IlCounterRatio = 150 / 104;

export default function IlCounter({ width = 150, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / IlCounterRatio;
  return (
    <Svg viewBox="0 0 150 104" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={76} cy={100} rx={62} ry={4} fill={c.pale} />
      <G transform="translate(46 8)">
        <Circle cx={30} cy={16} r={13} fill={c.skin2} />
        <Path d="M17 14c0-16 26-18 28-4-5-5-9-7-14-5-6-2-11 2-14 9z" fill={c.ink} />
        <Circle cx={26} cy={18} r={1.4} fill={c.ink} />
        <Circle cx={34} cy={18} r={1.4} fill={c.ink} />
        <Path d="M26 23c3 3 6 3 8 0" fill="none" stroke={c.ink} strokeWidth={1.4} strokeLinecap="round" />
        <Path d="M14 32h32v30H14z" fill={c.ink} />
        <Path d="M26 32h8v30h-8z" fill={c.ink2} />
        <Rect x={4} y={36} width={9} height={24} rx={4.5} fill={c.skin2} transform="rotate(-22 8 36)" />
        <Rect x={47} y={36} width={9} height={24} rx={4.5} fill={c.skin2} transform="rotate(22 52 36)" />
      </G>
      <Rect x={26} y={66} width={98} height={7} rx={3} fill={c.grey} />
      <Rect x={32} y={73} width={7} height={24} fill={c.road2} />
      <Rect x={111} y={73} width={7} height={24} fill={c.road2} />
      <G>
        <Ellipse cx={46} cy={64} rx={9} ry={3} fill={c.primaryDark} />
        <Ellipse cx={46} cy={60} rx={9} ry={3} fill={c.primary} />
        <Ellipse cx={46} cy={56} rx={9} ry={3} fill={c.primaryDark} />
        <Ellipse cx={46} cy={52} rx={9} ry={3} fill={c.primaryLight} />
        <Ellipse cx={66} cy={64} rx={9} ry={3} fill={c.primaryDark} />
        <Ellipse cx={66} cy={60} rx={9} ry={3} fill={c.primary} />
        <Ellipse cx={66} cy={56} rx={9} ry={3} fill={c.primaryLight} />
      </G>
      <Rect x={88} y={44} width={28} height={24} rx={4} fill={c.white} />
      <Rect x={88} y={44} width={28} height={8} rx={4} fill={c.ink} />
      <Rect x={88} y={49} width={28} height={3} fill={c.ink} />
      <G fill={c.grey}>
        <Rect x={92} y={55} width={5} height={4} rx={1} />
        <Rect x={99} y={55} width={5} height={4} rx={1} />
        <Rect x={106} y={55} width={5} height={4} rx={1} />
        <Rect x={92} y={61} width={5} height={4} rx={1} />
      </G>
      <Rect x={99} y={61} width={5} height={4} rx={1} fill={c.primary} />
    </Svg>
  );
}
