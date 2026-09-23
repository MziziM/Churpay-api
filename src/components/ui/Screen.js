import React from "react";
import { View, ScrollView, StyleSheet, useWindowDimensions, KeyboardAvoidingView, Platform } from "react-native";
import { SafeAreaView } from "react-native-safe-area-context";
import { useTheme } from "./theme";
import { contentColumnMaxWidth, tabletColumns, ui, UI_WIDE_MIN_WIDTH, useIsTablet, useWindowWidth } from "./scale";

/** A tablet page: the screen the phone already has on the left, what it can only reach by scrolling on the right.
 *  Below tablet size the two simply stack, so the phone keeps exactly the screen it has today. */
export const TwoColumns = ({ left, right, rightOnlyOnTablet = false }) => {
  const isTablet = useIsTablet();
  const width = useWindowWidth();
  if (!isTablet) {
    // rightOnlyOnTablet: the screen places those pieces itself on a phone, because stacking the right column under
    // the left one would reorder the phone screen. Without it the two simply stack, which keeps the phone order.
    return (
      <>
        {left}
        {rightOnlyOnTablet ? null : right}
      </>
    );
  }
  const { gap, left: leftWidth, right: rightWidth } = tabletColumns(width);
  return (
    // Top-aligned. This used to be `alignItems: center` with `flex: 1`, which on a tall tablet pushed both
    // columns into the middle of the screen and left a band of nothing above them on every tablet page.
    <View style={{ flexDirection: "row", alignItems: "flex-start", gap }}>
      <View style={{ width: leftWidth, flexGrow: 0, flexShrink: 0, gap: ui(14) }}>{left}</View>
      <View style={{ width: rightWidth, flexGrow: 0, flexShrink: 0, gap: ui(11) }}>{right}</View>
    </View>
  );
};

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
  tabletWide = false,
  tabletCenter = false,
}) => {
  const { palette, spacing } = useTheme();
  const viewportWidth = useWindowWidth(); // live on a fold: see scale.js
  // Only a screen that lays itself out in two columns takes the whole width of a tablet. Everything else keeps the
  // centred column, so converting screens one at a time never stretches the ones still to come.
  const onTablet = useIsTablet();
  const isTablet = onTablet && tabletWide;
  const tablet = isTablet ? tabletColumns(viewportWidth) : null;

  const resolvedHorizontalPadding =
    tablet // a two-column tablet page sets its own gutter, whatever the phone asked for
      ? tablet.pad
      : typeof horizontalPadding === "number"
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
      : tablet
        ? viewportWidth // a tablet page uses its whole width and splits it into columns itself
        : viewportWidth >= UI_WIDE_MIN_WIDTH
          ? contentColumnMaxWidth() // an unfolded phone or a phone on its side: a centred column, not a stretched screen
          : viewportWidth;
  const detachedFooterInset = footer && !footerAvoidsKeyboard ? 104 : 0;
  const bottomInset = (bottomBar ? bottomBarHeight + spacing.sm : 0) + detachedFooterInset;
  const baseContentStyle = {
    paddingTop: resolvedVerticalPadding,
    paddingBottom: resolvedVerticalPadding + bottomInset,
    gap: resolvedSectionGap,
    // A tablet page whose content cannot outgrow the screen sits in the middle of it, so the margin reads as
    // deliberate instead of as a screen that stopped half way. Only pages with bounded content ask for this:
    // centring a list that can overflow would push its first rows above the top of the scroll view.
    // Centring does not need the wide page: a form keeps its readable column on a tablet and simply sits in the
    // middle of the screen, rather than at the top with a band of nothing under it.
    ...(onTablet && tabletCenter ? { flexGrow: 1, justifyContent: "center" } : null),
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
