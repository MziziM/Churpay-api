import React from "react";
import { Pressable, Text } from "react-native";
import { useTheme } from "./theme";

export const LinkButton = ({ label, onPress, align = "center", disabled = false }) => {
  const { palette, typography, fonts } = useTheme();
  return (
    <Pressable
      onPress={onPress}
      disabled={disabled}
      style={({ pressed }) => ({ opacity: disabled ? 0.45 : pressed ? 0.82 : 1 })}
    >
      <Text
        style={{
          color: palette.primary,
          textAlign: align,
          fontSize: typography.small,
          fontFamily: fonts.bodyMedium || fonts.body,
        }}
      >
        {label}
      </Text>
    </Pressable>
  );
};
