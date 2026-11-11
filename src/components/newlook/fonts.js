// IBM Plex Mono for the new look's small labels (the demos' --mono). Re-saved with fontTools from the founder's
// "IBM_Plex_Mono,Syne" folder (the raw Regular file breaks some font readers), OFL licence beside it.
// App.js loads Figtree already; add these to its useFonts({...}) when the first new-look screen ships:
//   useFonts({ ...existing, ...NEWLOOK_FONTS })
// They are bundled assets, so an OTA update carries them (no store build).
export const NEWLOOK_FONTS = {
  IBMPlexMono_400Regular: require("../../../assets/fonts/IBMPlexMono-Regular.ttf"),
  IBMPlexMono_500Medium: require("../../../assets/fonts/IBMPlexMono-Medium.ttf"),
};
