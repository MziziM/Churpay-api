import React from "react";
import { Pressable, Text, StyleSheet, View } from "react-native";
import { useTheme } from "./theme";

export const PrimaryButton = ({ label, onPress, variant = "solid", disabled, loading, style }) => {
  const { palette, spacing, radius, fonts } = useTheme();
  const isSolid = variant === "solid";
  const isSecondary = variant === "secondary";

  const backgroundColor = isSolid ? palette.primary : isSecondary ? palette.focus : "transparent";
  const borderColor = isSolid ? "transparent" : palette.border;
  const textColor = isSolid ? palette.onPrimary : palette.text;

  return (
    <Pressable
      disabled={disabled || loading}
      onPress={onPress}
      style={({ pressed }) => [
        styles.base,
        {
          backgroundColor,
          borderColor,
          borderWidth: isSolid ? 0 : 1,
          height: 52,
          borderRadius: radius.pill,
          paddingHorizontal: spacing.xl,
          opacity: disabled || loading ? 0.6 : pressed ? 0.85 : 1,
        },
        style,
      ]}
    >
      <View style={styles.labelWrap}>
        <Text
          style={{
            color: textColor,
            fontFamily: fonts.display,
            fontSize: 15,
            letterSpacing: -0.15,
          }}
        >
          {loading ? "Please wait..." : label}
        </Text>
      </View>
    </Pressable>
  );
};

const styles = StyleSheet.create({
  base: {
    alignItems: "center",
    justifyContent: "center",
    borderWidth: 1,
  },
  labelWrap: {
    alignItems: "center",
    justifyContent: "center",
  },
});
