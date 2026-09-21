import React from "react";
import { View, ScrollView, StyleSheet, useWindowDimensions, KeyboardAvoidingView, Platform } from "react-native";
import { SafeAreaView } from "react-native-safe-area-context";
import { useTheme } from "./theme";
import { ui, UI_CONTENT_MAX_WIDTH, UI_WIDE_MIN_WIDTH, useWindowWidth } from "./scale";

export const Screen = ({
  children,
  footer,
  bottomBar,
  overlay,
  bottomBarHeight = ui(60),
  refreshControl,
  disableScroll = false,
  scrollViewRef,
  contentContainerStyle,
  footerContainerStyle,
  bottomBarContainerStyle,
  horizontalPadding,
  verticalPadding,
  sectionGap,
  maxWidth,
  backgroundColor,
  disableKeyboardAvoiding = false,
  footerAvoidsKeyboard = true,
  safeAreaEdges,
}) => {
  const { palette, spacing } = useTheme();
  const viewportWidth = useWindowWidth(); // live on a fold: see scale.js

  const resolvedHorizontalPadding =
    typeof horizontalPadding === "number"
      ? horizontalPadding
      : viewportWidth >= 1024
        ? spacing.xl
        : viewportWidth >= 768
          ? spacing.lg
          : spacing.lg;
  const resolvedVerticalPadding =
    typeof verticalPadding === "number" ? verticalPadding : viewportWidth >= 768 ? spacing.xl : spacing.md;
  const resolvedSectionGap =
    typeof sectionGap === "number" ? sectionGap : viewportWidth >= 420 ? spacing.lg : spacing.md + 2;
  const resolvedMaxWidth =
    typeof maxWidth === "number"
      ? maxWidth
      : viewportWidth >= 768
        ? Math.max(420, viewportWidth - resolvedHorizontalPadding * 2)
        : viewportWidth >= UI_WIDE_MIN_WIDTH
          ? UI_CONTENT_MAX_WIDTH // an unfolded phone: a centred column, not a stretched phone screen
          : viewportWidth;
  const detachedFooterInset = footer && !footerAvoidsKeyboard ? 104 : 0;
  const bottomInset = (bottomBar ? bottomBarHeight + spacing.sm : 0) + detachedFooterInset;
  const baseContentStyle = {
    paddingTop: resolvedVerticalPadding,
    paddingBottom: resolvedVerticalPadding + bottomInset,
    gap: resolvedSectionGap,
  };
  const combinedContentStyle = [baseContentStyle, contentContainerStyle];

  const content = (
    <View style={styles.centerWrap}>
      <View style={[styles.contentWrap, { paddingHorizontal: resolvedHorizontalPadding, maxWidth: resolvedMaxWidth }]}>
        {disableScroll ? (
          <View style={[styles.staticContent, combinedContentStyle]}>{children}</View>
        ) : (
          <ScrollView
            ref={scrollViewRef}
            contentContainerStyle={combinedContentStyle}
            showsVerticalScrollIndicator={false}
            refreshControl={refreshControl}
            keyboardShouldPersistTaps="always"
            keyboardDismissMode={Platform.OS === "ios" ? "interactive" : "none"}
          >
            {children}
          </ScrollView>
        )}
        {footer && footerAvoidsKeyboard ? (
          <View style={[{ paddingVertical: spacing.lg }, footerContainerStyle]}>{footer}</View>
        ) : null}
      </View>
    </View>
  );

  return (
    <SafeAreaView edges={safeAreaEdges} style={[styles.safe, { backgroundColor: backgroundColor || palette.background }]}>
      <View pointerEvents="none" style={StyleSheet.absoluteFillObject}>
      </View>
      {disableKeyboardAvoiding ? (
        <View style={styles.keyboardWrap}>{content}</View>
      ) : (
        <KeyboardAvoidingView
          style={styles.keyboardWrap}
          behavior={Platform.OS === "ios" ? "padding" : "height"}
          enabled
          keyboardVerticalOffset={0}
        >
          {content}
        </KeyboardAvoidingView>
      )}
      {bottomBar ? (
        <View
          style={[
            styles.bottomBar,
            {
              paddingHorizontal: resolvedHorizontalPadding,
              paddingBottom: spacing.xs,
              backgroundColor: backgroundColor || palette.background,
            },
            bottomBarContainerStyle,
          ]}
        >
          <View style={{ width: "100%", maxWidth: resolvedMaxWidth, alignSelf: "center" }}>{bottomBar}</View>
        </View>
      ) : null}
      {footer && !footerAvoidsKeyboard ? (
        <View
          pointerEvents="box-none"
          style={[
            styles.detachedFooter,
            {
              paddingHorizontal: resolvedHorizontalPadding,
              paddingBottom: spacing.xs,
            },
            footerContainerStyle,
          ]}
        >
          <View style={{ width: "100%", maxWidth: resolvedMaxWidth, alignSelf: "center" }}>{footer}</View>
        </View>
      ) : null}
      {overlay}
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
  },
  staticContent: {
    flex: 1,
  },
  bottomBar: {
    width: "100%",
  },
  detachedFooter: {
    position: "absolute",
    left: 0,
    right: 0,
    bottom: 0,
  },
  ambientTop: {
    position: "absolute",
    top: -120,
    right: -90,
    width: 300,
    height: 300,
    borderRadius: 150,
  },
  ambientBottom: {
    position: "absolute",
    bottom: -150,
    left: -110,
    width: 340,
    height: 340,
    borderRadius: 170,
  },
});
