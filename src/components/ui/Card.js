import React from "react";
import { View, StyleSheet } from "react-native";
import { useTheme } from "./theme";

export const Card = ({ children, style, padding }) => {
  const { palette, spacing, radius } = useTheme();
  const pad = padding ?? spacing.lg;

  return (
    <View
      style={[
        styles.base,
        {
          backgroundColor: palette.card,
          borderRadius: radius.lg,
          borderWidth: 1,
          borderColor: palette.border,
          padding: pad,
        },
        style,
      ]}
    >
      {children}
    </View>
  );
};

const styles = StyleSheet.create({
  base: {},
});
