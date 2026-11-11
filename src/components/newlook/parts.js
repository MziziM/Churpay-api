// The new look's shared pieces for the apps, matching the app demos' CSS (scratchpad app3/index.html):
//   Label (.label)  StatusWord (.k-row em / em.need)  Card (.k-card)  Row (.k-row + .k-ic)  Button (.k-cta / .k-cta.g)
//   SmallButton (.k-b / .k-b.s)  CircleButton (.k-circ)  Seg (.k-seg)  Chips (.k-quick, chosen = teal)
//   PagePills (.k-chips, chosen = ink: navigation)  HeaderCard (.k-ah, + optional pills inside)  HomeCard (.k-hc)
// Rules carried over: status is a word (grey when fine, ink and bold when someone is needed), never a coloured pill;
// words that do something are pill buttons; black is only for the main action; a chosen choice is teal.
import React from "react";
import { Image, Pressable, Text, View } from "react-native";
import * as Illos from "../../illustrations";
import { C, F, R, s } from "./tokens";
import { CoverPhoto } from "../ui/ChurchHeader";

/** One Sunday objects drawing by id; `paper` matches the surface it sits on (soft square, card, chosen teal). */
export function Drawing({ id, width, paper, ink, style }) {
  const Comp = Illos[Illos.BY_ID[id] || "ObMore"];
  return Comp ? <Comp width={width} paper={paper} ink={ink} style={style} /> : null;
}

const hit = ({ pressed }) => (pressed ? { opacity: 0.85, transform: [{ scale: 0.98 }] } : null);

/** Small letter-spaced caps in IBM Plex Mono. */
export function Label({ children, style }) {
  return (
    <Text style={[{ fontFamily: F.mono, fontSize: s(12), letterSpacing: s(12) * 0.08, textTransform: "uppercase", color: C.muted }, style]}>
      {children}
    </Text>
  );
}

/** Status as a word: grey when fine, ink and bold when someone must act. */
export function StatusWord({ children, need = false, dark = false, style }) {
  return (
    <Text
      style={[
        { fontFamily: need ? F.bold : F.medium, fontSize: s(13.5), color: need ? (dark ? C.white : C.ink) : dark ? C.darkMuted : C.muted },
        style,
      ]}
    >
      {children}
    </Text>
  );
}

export function Card({ children, style, dark = false }) {
  return (
    <View
      style={[
        { backgroundColor: dark ? C.darkCard : C.white, borderWidth: 1, borderColor: dark ? C.darkLine : C.line, borderRadius: s(R.card), paddingVertical: s(4), paddingHorizontal: s(14) },
        style,
      ]}
    >
      {children}
    </View>
  );
}

/** A row: drawing in a soft square, title and detail, then a status word or a button. `first` drops the top line. */
export function Row({ illo, image, title, detail, word, need = false, right, onPress, first = false, style }) {
  const body = (
    <View
      style={[
        { flexDirection: "row", alignItems: "center", gap: s(12), paddingVertical: s(10), borderTopWidth: first ? 0 : 1, borderTopColor: C.line },
        style,
      ]}
    >
      {/* the church's own photo (a calendar activity, an event poster) takes the drawing's place, a little larger */}
      {image ? (
        <Image source={{ uri: image }} style={{ width: s(56), height: s(56), borderRadius: s(12), backgroundColor: C.soft }} resizeMode="cover" accessibilityIgnoresInvertColors />
      ) : illo ? (
        <View style={{ width: s(40), height: s(40), borderRadius: s(12), backgroundColor: C.soft, alignItems: "center", justifyContent: "center" }}>
          <Drawing id={illo} width={s(32)} paper={C.soft} />
        </View>
      ) : null}
      <View style={{ flex: 1, minWidth: 0 }}>
        <Text style={{ fontFamily: F.semibold, fontSize: s(16), color: C.ink }} numberOfLines={2}>
          {title}
        </Text>
        {detail || word ? (
          <Text style={{ fontFamily: F.regular, fontSize: s(13.5), color: C.muted }} numberOfLines={2}>
            {word ? <StatusWord need={need}>{word}</StatusWord> : null}
            {word && detail ? " · " : null}
            {detail}
          </Text>
        ) : null}
      </View>
      {right || null}
    </View>
  );
  return onPress ? (
    <Pressable onPress={onPress} style={hit} accessibilityRole="button">
      {body}
    </Pressable>
  ) : (
    body
  );
}

/** The big pill (52pt): black for the one main action, `ghost` for a second way. */
export function Button({ children, onPress, ghost = false, disabled = false, style }) {
  return (
    <Pressable
      onPress={disabled ? undefined : onPress}
      accessibilityRole="button"
      accessibilityState={{ disabled }}
      style={(st) => [
        {
          height: s(52),
          borderRadius: R.pill,
          alignItems: "center",
          justifyContent: "center",
          backgroundColor: ghost ? C.white : C.ink,
          borderWidth: ghost ? 1 : 0,
          borderColor: C.line,
          opacity: disabled ? 0.45 : 1,
          alignSelf: "stretch",
        },
        hit(st),
        style,
      ]}
    >
      <Text style={{ fontFamily: F.semibold, fontSize: s(15.5), color: ghost ? C.ink : C.white }}>{children}</Text>
    </Pressable>
  );
}

/** The small pill a row ends with (30pt): white with a hairline, or `solid` black when it is the thing to do now. */
export function SmallButton({ children, onPress, solid = false, style }) {
  return (
    <Pressable
      onPress={onPress}
      accessibilityRole="button"
      style={(st) => [
        { height: s(30), paddingHorizontal: s(13), borderRadius: R.pill, borderWidth: 1, borderColor: solid ? C.ink : C.line, backgroundColor: solid ? C.ink : C.white, alignItems: "center", justifyContent: "center", alignSelf: "flex-start" },
        hit(st),
        style,
      ]}
    >
      <Text style={{ fontFamily: F.medium, fontSize: s(13), color: solid ? C.white : C.ink }}>{children}</Text>
    </Pressable>
  );
}

/** The round 38pt button in a header (back, download, history). Pass an icon or a character. */
export function CircleButton({ children, onPress, label, dark = false }) {
  return (
    <Pressable
      onPress={onPress}
      accessibilityRole="button"
      accessibilityLabel={label}
      style={(st) => [
        { width: s(38), height: s(38), borderRadius: s(19), borderWidth: 1, borderColor: dark ? "#3A403D" : C.line, alignItems: "center", justifyContent: "center" },
        hit(st),
      ]}
    >
      {typeof children === "string" ? <Text style={{ fontSize: s(16), color: dark ? C.white : C.ink }}>{children}</Text> : children}
    </Pressable>
  );
}

/** A two-to-four way switch inside one pill (.k-seg); the chosen part is teal. */
export function Seg({ options, value, onChange }) {
  return (
    <View style={{ flexDirection: "row", backgroundColor: C.white, borderWidth: 1, borderColor: C.line, borderRadius: R.pill, padding: s(3) }}>
      {options.map((o) => {
        const on = o.value === value;
        return (
          <Pressable
            key={String(o.value)}
            onPress={() => onChange && onChange(o.value)}
            accessibilityRole="button"
            accessibilityState={{ selected: on }}
            style={{ flex: 1, height: s(34), borderRadius: R.pill, alignItems: "center", justifyContent: "center", backgroundColor: on ? C.tealPale : "transparent" }}
          >
            <Text style={{ fontFamily: on ? F.semibold : F.regular, fontSize: s(13), color: on ? C.tealInk : C.muted }}>{o.label}</Text>
          </Pressable>
        );
      })}
    </View>
  );
}

/** Choices as pills (.k-quick): the chosen one is teal-pale with a teal edge. */
export function Chips({ options, value, onChange, style }) {
  return (
    <View style={[{ flexDirection: "row", flexWrap: "wrap", gap: s(6) }, style]}>
      {options.map((o) => {
        const on = Array.isArray(value) ? value.includes(o.value) : o.value === value;
        return (
          <Pressable
            key={String(o.value)}
            onPress={() => onChange && onChange(o.value)}
            accessibilityRole="button"
            accessibilityState={{ selected: on }}
            style={{ height: s(40), paddingHorizontal: s(16), borderRadius: R.pill, borderWidth: 1, borderColor: on ? C.teal : C.line, backgroundColor: on ? C.tealPale : C.white, justifyContent: "center" }}
          >
            <Text style={{ fontFamily: on ? F.semibold : F.regular, fontSize: s(15), color: on ? C.tealInk : C.ink }}>{o.label}</Text>
          </Pressable>
        );
      })}
    </View>
  );
}

/** Page pills (.k-chips): moving between a page's parts. Navigation, so the chosen one is ink, not teal. */
export function PagePills({ options, value, onChange, style }) {
  return (
    <View style={[{ flexDirection: "row", flexWrap: "wrap", gap: s(6) }, style]}>
      {options.map((o) => {
        const on = o.value === value;
        return (
          <Pressable
            key={String(o.value)}
            onPress={() => onChange && onChange(o.value)}
            accessibilityRole="tab"
            accessibilityState={{ selected: on }}
            style={{ height: s(34), paddingHorizontal: s(14), borderRadius: R.pill, borderWidth: 1, borderColor: on ? C.ink : C.line, backgroundColor: on ? C.ink : C.white, justifyContent: "center" }}
          >
            <Text style={{ fontFamily: F.regular, fontSize: s(14), color: on ? C.white : C.ink }}>
              {o.label}
              {o.count != null ? <Text style={{ fontFamily: F.mono, fontSize: s(12), opacity: 0.65 }}>{`  ${o.count}`}</Text> : null}
            </Text>
          </Pressable>
        );
      })}
    </View>
  );
}

/**
 * Every app tab that is not Home: one card with the page's drawing and its name in bold (.k-ah).
 * `onBack` adds the round back button on the left, `right` a round button on the right; `pills` (PagePills
 * options) sit inside the card under a hairline, as on the portal's page header.
 */
export function HeaderCard({ illo, title, onBack, right, pills, pill, onPill, dark = false, style }) {
  return (
    <View style={[{ backgroundColor: dark ? C.darkCard : C.white, borderWidth: 1, borderColor: dark ? C.darkLine : C.line, borderRadius: s(R.card) }, style]}>
      <View style={{ flexDirection: "row", alignItems: "center", gap: s(12), paddingVertical: s(10), paddingHorizontal: s(12) }}>
        {onBack ? (
          <CircleButton onPress={onBack} label="Back" dark={dark}>
            ←
          </CircleButton>
        ) : null}
        {illo ? <Drawing id={illo} width={s(40)} paper={dark ? C.darkCard : C.white} ink={dark ? C.white : undefined} /> : null}
        <Text style={{ flex: 1, fontFamily: F.semibold, fontSize: s(21), letterSpacing: -s(21) * 0.02, color: dark ? C.white : C.ink }} numberOfLines={1}>
          {title}
        </Text>
        {right || null}
      </View>
      {pills && pills.length ? (
        <View style={{ borderTopWidth: 1, borderTopColor: dark ? C.darkLine : C.line, paddingVertical: s(10), paddingHorizontal: s(12) }}>
          <PagePills options={pills} value={pill} onChange={onPill} />
        </View>
      ) : null}
    </View>
  );
}

/**
 * Home: one card (.k-hc). A: the church's cover with its logo on the edge. B (no cover): the church's name with a
 * drawing. Under a hairline: the greeting and one button.
 */
export function HomeCard({ coverUri, coverFocus, logoUri, initials, churchName, place, greeting, children, illo = "ob-church", style }) {
  // the church's own branding stays (founder 2026-11-11: "on member app we should not strip away church branding"):
  // its cover (held where the church set it in the portal), its logo large and centred, its welcome line. The drawing
  // only stands in when the church has neither a cover nor a logo.
  const hasCover = Boolean(coverUri);
  const hasLogo = Boolean(String(logoUri || "").trim());
  return (
    <View style={[{ backgroundColor: C.white, borderWidth: 1, borderColor: C.line, borderRadius: s(R.home), overflow: "hidden", alignItems: "center" }, style]}>
      {hasCover ? <CoverPhoto uri={coverUri} focus={coverFocus} height={s(140)} /> : null}
      {hasLogo ? (
        <View
          style={{ marginTop: hasCover ? -s(48) : s(18), width: s(96), height: s(96), borderRadius: s(48), backgroundColor: C.white, borderWidth: 4, borderColor: C.white, overflow: "hidden", alignItems: "center", justifyContent: "center" }}
        >
          <Image source={{ uri: logoUri }} style={{ width: s(80), height: s(80) }} resizeMode="contain" accessibilityLabel={churchName} />
        </View>
      ) : hasCover ? (
        <View style={{ marginTop: -s(34), width: s(68), height: s(68), borderRadius: s(34), backgroundColor: C.white, borderWidth: 4, borderColor: C.white, alignItems: "center", justifyContent: "center" }}>
          <Text style={{ fontFamily: F.semibold, fontSize: s(20), color: C.ink }}>{initials}</Text>
        </View>
      ) : (
        <View style={{ paddingTop: s(18) }}>
          <Drawing id={illo} width={s(72)} />
        </View>
      )}
      <View style={{ paddingTop: s(6), paddingBottom: greeting || children ? 0 : s(16), paddingHorizontal: s(16), alignItems: "center" }}>
        <Text style={{ fontFamily: F.bold, fontSize: s(17), color: C.ink, textAlign: "center" }}>{churchName}</Text>
        {place ? <Text style={{ fontFamily: F.regular, fontSize: s(12.5), color: C.muted }}>{place}</Text> : null}
      </View>
      {greeting || children ? (
        <View style={{ alignSelf: "stretch", borderTopWidth: 1, borderTopColor: C.line, marginTop: s(12), paddingVertical: s(12), paddingHorizontal: s(16), gap: s(4) }}>
          {greeting ? <Text style={{ fontFamily: F.light, fontSize: s(26), letterSpacing: -s(26) * 0.03, color: C.ink }}>{greeting}</Text> : null}
          {children}
        </View>
      ) : null}
    </View>
  );
}
