// From brand/illustrations/churpay-illustrations.svg (ob-chat), written by hand to match the generated ones: a
// WhatsApp chat (founder 2026-10-19: the visitor's yes to WhatsApp from the church on the door tablet).
// The green is WhatsApp's own and stays in every palette, like the Churpay teal on the spaza sign.
import React from 'react';
import Svg, { Ellipse, G, Path, Rect } from 'react-native-svg';
import { usePalette } from './palette';

export const ObChatRatio = 64 / 60;

export default function ObChat({ width = 64, height, palette, dark, style, ...rest }) {
  const c = usePalette(palette, dark);
  const h = height ?? width / ObChatRatio;
  return (
    <Svg viewBox="0 0 64 60" width={width} height={h} style={style} {...rest}>
      <Ellipse cx={32} cy={57} rx={24} ry={2.5} fill={c.grey} />
      <Path d="M30 8h22a6 6 0 0 1 6 6v14a6 6 0 0 1-6 6h-3l1 6-7-6H30a6 6 0 0 1-6-6V14a6 6 0 0 1 6-6z" fill={c.primaryLight} />
      <Path d="M12 18h24a6 6 0 0 1 6 6v16a6 6 0 0 1-6 6H20l-8 6 1.5-6H12a6 6 0 0 1-6-6V24a6 6 0 0 1 6-6z" fill="#25D366" />
      <G transform="translate(15 22.5) scale(.62)">
        <Path d="M6.6 10.8c1.4 2.8 3.8 5.1 6.6 6.6l2.2-2.2c.3-.3.7-.4 1-.2 1.1.4 2.3.6 3.6.6.6 0 1 .4 1 1V20c0 .6-.4 1-1 1C10.6 21 3 13.4 3 4c0-.6.4-1 1-1h3.5c.6 0 1 .4 1 1 0 1.3.2 2.5.6 3.6.1.4 0 .7-.2 1L6.6 10.8z" fill={c.white} />
      </G>
      <Rect x={30} y={26} width={8} height={2.6} rx={1.3} fill={c.white} />
      <Rect x={30} y={32} width={6} height={2.6} rx={1.3} fill={c.white} opacity={0.8} />
      <Rect x={35} y={14} width={16} height={2.6} rx={1.3} fill={c.white} opacity={0.9} />
    </Svg>
  );
}
