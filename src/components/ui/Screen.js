import React from "react";
import { View, ScrollView, StyleSheet, useWindowDimensions, KeyboardAvoidingView, Platform, Keyboard, TextInput } from "react-native";
import { SafeAreaView, useSafeAreaInsets } from "react-native-safe-area-context";
import { useTheme } from "./theme";
import { contentColumnMaxWidth, setSafeSideInset, tabletColumns, ui, UI_WIDE_MIN_WIDTH, useIsTablet, useWindowWidth } from "./scale";

/** A tablet page: the screen the phone already has on the left, what it can only reach by scrolling on the right.
 *  Below tablet size the two simply stack, so the phone keeps exactly the screen it has today. */
// TwoColumns used to put `left` and `right` side by side on a tablet. The founder asked (2026-09-23) for every
// tablet page to be one wide column instead — a short right column beside a long left one left too much empty
// space. So on a tablet it now lays out exactly as on a phone, just wider: left, then right (and pieces marked
// rightOnlyOnTablet, which only existed to fill the old side column, are left out as on a phone).
export const TwoColumns = ({ left, right, rightOnlyOnTablet = false }) => (
  <>
    {left}
    {rightOnlyOnTablet ? null : right}
  </>
);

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
  tabletEdgeToEdge = false,
}) => {
  const { palette, spacing } = useTheme();
  const viewportWidth = useWindowWidth(); // live on a fold: see scale.js
  // Only a screen that lays itself out in two columns takes the whole width of a tablet. Everything else keeps the
  // centred column, so converting screens one at a time never stretches the ones still to come.
  const onTablet = useIsTablet();
  // On a tablet the side safe areas are mirrored: a camera on one long edge would otherwise push the wide page across.
  const insets = useSafeAreaInsets();
  const requestedEdges = safeAreaEdges || ["top", "right", "bottom", "left"];
  const mirrorSides = onTablet && (requestedEdges.includes("left") || requestedEdges.includes("right"));
  const sideInset = mirrorSides ? Math.max(insets.left || 0, insets.right || 0) : 0;
  const resolvedSafeAreaEdges = mirrorSides ? requestedEdges.filter((edge) => edge !== "left" && edge !== "right") : safeAreaEdges;
  React.useEffect(() => {
    setSafeSideInset(sideInset);
  }, [sideInset]);
  // every page on a tablet uses its full width now, whether or not it asked for the tablet layout
  const isTablet = onTablet;
  const tablet = isTablet ? tabletColumns(viewportWidth) : null;

  const resolvedHorizontalPadding =
    tablet // a two-column tablet page sets its own gutter, whatever the phone asked for…
      ? tabletEdgeToEdge
        ? 0 // …except a page that asks to run edge to edge: the kiosk and the welcome screen (founder 2026-11-15)
        : tablet.pad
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
  // The page shrinks for the keyboard but never scrolled to the field being typed in, so a box low on the page
  // (a prayer request, a reason) sat under the keyboard. When the keyboard opens, bring the focused field into view.
  const ownScrollRef = React.useRef(null);
  const scrollState = React.useRef({ y: 0, height: 0 });
  const setScrollRef = React.useCallback(
    (node) => {
      ownScrollRef.current = node;
      if (typeof scrollViewRef === "function") scrollViewRef(node);
      else if (scrollViewRef) scrollViewRef.current = node;
    },
    [scrollViewRef]
  );
  React.useEffect(() => {
    if (disableScroll) return undefined;
    const sub = Keyboard.addListener("keyboardDidShow", () => {
      setTimeout(() => {
        const scroll = ownScrollRef.current;
        const input = TextInput.State?.currentlyFocusedInput?.();
        const inner = scroll?.getInnerViewRef?.();
        if (!scroll || !input || !inner || typeof input.measureLayout !== "function") return;
        try {
          input.measureLayout(
            inner,
            (_x, y, _w, h) => {
              const { y: offset, height: visible } = scrollState.current;
              if (!visible) return;
              const bottom = y + h + 24;
              if (bottom > offset + visible) scroll.scrollTo({ y: Math.max(0, bottom - visible), animated: true });
              else if (y < offset) scroll.scrollTo({ y: Math.max(0, y - 24), animated: true });
            },
            () => {}
          );
        } catch (_e) {
          // best effort: a field outside this page's scroll view simply stays where it is
        }
      }, 60);
    });
    return () => sub.remove();
  }, [disableScroll]);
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
            ref={setScrollRef}
            onLayout={(e) => { scrollState.current.height = e.nativeEvent.layout.height; }}
            onScroll={(e) => { scrollState.current.y = e.nativeEvent.contentOffset.y; }}
            scrollEventThrottle={32}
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
    <SafeAreaView edges={resolvedSafeAreaEdges} style={[styles.safe, { backgroundColor: backgroundColor || palette.background, paddingHorizontal: sideInset }]}>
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
