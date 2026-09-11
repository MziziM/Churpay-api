// Generated from brand/illustrations/churpay-illustrations.svg — do not edit by hand.
import React from 'react';
import Svg, { Circle, Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const IlSundayRatio = 392 / 150;

export default function IlSunday({ width = 392, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / IlSundayRatio;
  return (
    <Svg viewBox="0 0 392 150" width={width} height={h} style={style} {...rest}>
      <Rect width={392} height={150} fill={c.sky} />
      <G fill={c.white}>
        <Ellipse cx={60} cy={30} rx={24} ry={8} />
        <Ellipse cx={320} cy={24} rx={20} ry={7} />
      </G>
      <Rect x={126} y={70} width={140} height={60} fill={c.white} />
      <Path d="M118 72l78-42 78 42z" fill={c.primary} />
      <Rect x={180} y={18} width={32} height={56} fill={c.primaryLight} />
      <Path d="M180 18l16-16 16 16z" fill={c.primaryDark} />
      <Rect x={194} y={-2} width={4} height={10} fill={c.primaryDark} />
      <Rect x={190} y={1} width={12} height={4} fill={c.primaryDark} />
      <Path d="M188 130v-24a8 8 0 0 1 16 0v24z" fill={c.ink} />
      <G fill={c.pale}>
        <Path d="M144 116v-14a6 6 0 0 1 12 0v14z" />
        <Path d="M236 116v-14a6 6 0 0 1 12 0v14z" />
      </G>
      <Rect x={0} y={130} width={392} height={20} fill={c.grey} />
      <G>
        <Rect x={40} y={110} width={5} height={22} fill={c.ink2} />
        <Circle cx={42} cy={104} r={14} fill={c.primaryDark} />
        <Circle cx={36} cy={98} r={9} fill={c.primary} />
        <Rect x={346} y={112} width={5} height={20} fill={c.ink2} />
        <Circle cx={348} cy={106} r={13} fill={c.primaryDark} />
      </G>
      <G transform="translate(84 96)">
        <Circle cx={8} cy={6} r={6} fill={c.skin0} />
        <Path d="M1 6c0-8 14-8 14-2-3-3-11-3-14 2z" fill={c.ink} />
        <Path d="M2 12h12v18H2z" fill={c.primary} />
        <Rect x={3} y={30} width={4} height={8} fill={c.ink} />
        <Rect x={9} y={30} width={4} height={8} fill={c.ink} />
      </G>
      <G transform="translate(104 100)">
        <Circle cx={6} cy={5} r={5} fill={c.skin2} />
        <Path d="M1 4c1-6 10-6 10 0z" fill={c.ink} />
        <Path d="M1 10h10v14H1z" fill={c.white} />
        <Rect x={2} y={24} width={3} height={10} fill={c.ink2} />
        <Rect x={7} y={24} width={3} height={10} fill={c.ink2} />
      </G>
      <G transform="translate(280 98)">
        <Circle cx={8} cy={6} r={6} fill={c.skin1} />
        <Path d="M2 5c0-8 13-8 13 0-2-2-4-3-6-1-3-2-5-1-7 1z" fill={c.ink} />
        <Path d="M2 12h12v17H2z" fill={c.ink} />
        <Rect x={3} y={29} width={4} height={8} fill={c.ink2} />
        <Rect x={9} y={29} width={4} height={8} fill={c.ink2} />
        <Rect x={-5} y={18} width={8} height={10} rx={2} fill={c.primary} />
      </G>
      <G transform="translate(300 106)">
        <Circle cx={5} cy={5} r={4} fill={c.skin1} />
        <Path d="M1 4c0-5 8-5 8 0z" fill={c.ink} />
        <Path d="M2 9h6v10H2z" fill={c.primaryLight} />
        <Rect x={2} y={19} width={2.5} height={6} fill={c.ink} />
        <Rect x={5.5} y={19} width={2.5} height={6} fill={c.ink} />
      </G>
    </Svg>
  );
}
