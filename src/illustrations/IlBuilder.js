// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const IlBuilderRatio = 150 / 104;

export default function IlBuilder({ width = 150, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / IlBuilderRatio;
  return (
    <Svg viewBox="0 0 150 104" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={86} cy={100} rx={60} ry={4} fill={c.pale} />
      <G transform="translate(64 26)">
        <Path d="M0 70L40 18l40 52z" fill="none" stroke={c.primaryDark} strokeWidth={5} strokeLinejoin="round" />
        <Path d="M40 18v52M20 44l20 26M60 44L40 70" stroke={c.primary} strokeWidth={4} />
        <Rect x={-6} y={70} width={92} height={8} rx={3} fill={c.ink} />
      </G>
      <G transform="translate(10 20)">
        <Path d="M6 18c0-10 8-16 16-16s16 6 16 16z" fill={c.white} />
        <Rect x={2} y={16} width={40} height={5} rx={2.5} fill={c.grey} />
        <Circle cx={22} cy={24} r={10} fill={c.skin1} />
        <Circle cx={18} cy={24} r={1.3} fill={c.ink} />
        <Circle cx={26} cy={24} r={1.3} fill={c.ink} />
        <Path d="M10 36h24v30H10z" fill={c.ink} />
        <Path d="M14 36h16v30H14z" fill={c.primary} />
        <Rect x={2} y={38} width={8} height={22} rx={4} fill={c.skin1} />
        <Rect x={34} y={38} width={8} height={18} rx={4} fill={c.skin1} />
        <Rect x={30} y={52} width={22} height={14} rx={2} fill={c.white} />
        <Path d="M33 56h16M33 60h12" stroke={c.pale} strokeWidth={2} />
        <Rect x={11} y={66} width={9} height={18} fill={c.ink2} />
        <Rect x={24} y={66} width={9} height={18} fill={c.ink2} />
      </G>
    </Svg>
  );
}
