import React, { useState } from "react";
import { View, Text, TextInput, StyleSheet } from "react-native";
import { useTheme } from "./theme";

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
  const { palette, spacing, radius, typography, fonts } = useTheme();
  const [focused, setFocused] = useState(false);

  return (
    <View style={{ gap: spacing.xs }}>
      {label ? (
        <Text style={{ color: palette.muted, fontSize: typography.small, fontFamily: fonts.bodyMedium || fonts.body }}>
          {label}
        </Text>
      ) : null}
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
            borderColor: focused ? palette.primary : palette.border,
            backgroundColor: palette.elevated || palette.card,
            borderRadius: radius.sm,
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
      {helper ? (
        <Text style={{ color: palette.muted, fontSize: typography.small, fontFamily: fonts.body }}>{helper}</Text>
      ) : null}
    </View>
  );
};

const styles = StyleSheet.create({
  input: {
    borderWidth: 1,
  },
});
