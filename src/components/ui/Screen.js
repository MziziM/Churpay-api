import React from "react";
import { View, ScrollView, StyleSheet, useWindowDimensions, KeyboardAvoidingView, Platform } from "react-native";
import { SafeAreaView } from "react-native-safe-area-context";
import { useTheme } from "./theme";

export const Screen = ({
  children,
  footer,
  bottomBar,
  bottomBarHeight = 72,
  refreshControl,
  disableScroll = false,
  contentContainerStyle,
  footerContainerStyle,
  bottomBarContainerStyle,
}) => {
  const { palette, spacing } = useTheme();
  const { width: viewportWidth } = useWindowDimensions();

  const horizontalPadding = viewportWidth >= 768 ? spacing.xxl : viewportWidth >= 420 ? spacing.xl : spacing.lg;
  const verticalPadding = viewportWidth >= 768 ? spacing.xxl : viewportWidth >= 420 ? spacing.xl : spacing.lg;
  const sectionGap = viewportWidth >= 420 ? spacing.xl : spacing.lg;
  const maxWidth = viewportWidth >= 1024 ? 820 : viewportWidth >= 768 ? 680 : 520;
  const bottomInset = bottomBar ? bottomBarHeight + spacing.md : 0;

  return (
    <SafeAreaView style={[styles.safe, { backgroundColor: palette.background }]}>
      <KeyboardAvoidingView style={styles.keyboardWrap} behavior={Platform.OS === "ios" ? "padding" : undefined}>
        <View style={styles.centerWrap}>
          <View style={[styles.contentWrap, { paddingHorizontal: horizontalPadding, maxWidth }]}>
            <ScrollView
              contentContainerStyle={[
                { paddingTop: verticalPadding, paddingBottom: verticalPadding + bottomInset, gap: sectionGap },
                contentContainerStyle,
              ]}
              showsVerticalScrollIndicator={false}
              refreshControl={refreshControl}
              scrollEnabled={!disableScroll}
              keyboardShouldPersistTaps="handled"
            >
              {children}
            </ScrollView>
            {footer ? <View style={[{ paddingVertical: spacing.lg }, footerContainerStyle]}>{footer}</View> : null}
          </View>
        </View>
      </KeyboardAvoidingView>
      {bottomBar ? (
        <View
          style={[
            styles.bottomBar,
            { paddingHorizontal: horizontalPadding, paddingBottom: spacing.md, backgroundColor: palette.background },
            bottomBarContainerStyle,
          ]}
        >
          <View style={{ width: "100%", maxWidth, alignSelf: "center" }}>{bottomBar}</View>
        </View>
      ) : null}
    </SafeAreaView>
  );
};

const styles = StyleSheet.create({
  safe: { flex: 1 },
  keyboardWrap: { flex: 1 },
  centerWrap: {
    flex: 1,
    alignItems: "center",
  },
  contentWrap: {
    flex: 1,
    width: "100%",
    maxWidth: 520,
  },
  bottomBar: {
    width: "100%",
  },
});
