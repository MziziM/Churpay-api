import React, { useState } from "react";
import { View, Text, TextInput, StyleSheet } from "react-native";
import { useTheme } from "./theme";
import { LiquidGlassSurface } from "./LiquidGlassSurface";

export const TextField = ({
  label,
  placeholder,
  value,
  onChangeText,
  keyboardType = "default",
  secureTextEntry,
  helper,
  inputStyle,
  InputComponent = TextInput,
  onFocus,
  onBlur,
  ...rest
}) => {
  const { palette, spacing, radius, typography, fonts, scheme } = useTheme();
  const [focused, setFocused] = useState(false);

  return (
    <View style={{ gap: spacing.xs }}>
      {label ? (
        <Text style={{ color: palette.muted, fontSize: typography.small, fontFamily: fonts.bodyMedium || fonts.body }}>
          {label}
        </Text>
      ) : null}
      <View
        style={{
          borderRadius: radius.sm,
          borderWidth: focused ? 1.25 : StyleSheet.hairlineWidth,
          borderColor: focused ? palette.primary : scheme === "dark" ? "rgba(255,255,255,0.14)" : "rgba(255,255,255,0.82)",
          overflow: "hidden",
        }}
      >
        <LiquidGlassSurface
          pointerEvents="none"
          fallbackColor={scheme === "dark" ? "rgba(28,29,33,0.74)" : "rgba(255,255,255,0.66)"}
          tintColor={scheme === "dark" ? "rgba(24,25,29,0.58)" : "rgba(255,255,255,0.48)"}
          style={StyleSheet.absoluteFillObject}
        />
        <InputComponent
          value={value}
          onChangeText={onChangeText}
          placeholder={placeholder}
          keyboardType={keyboardType}
          secureTextEntry={secureTextEntry}
          placeholderTextColor={palette.muted}
          onFocus={(event) => {
            setFocused(true);
            onFocus?.(event);
          }}
          onBlur={(event) => {
            setFocused(false);
            onBlur?.(event);
          }}
          style={[
            styles.input,
            {
              backgroundColor: "transparent",
              paddingHorizontal: 14,
              paddingVertical: 14,
              color: palette.text,
              fontSize: 14,
              fontFamily: fonts.bodyMedium || fonts.body,
            },
            inputStyle,
          ]}
          {...rest}
        />
      </View>
      {helper ? (
        <Text style={{ color: palette.muted, fontSize: typography.small, fontFamily: fonts.body }}>{helper}</Text>
      ) : null}
    </View>
  );
};

const styles = StyleSheet.create({
  input: {
    borderWidth: 0,
  },
});
