# Add project specific ProGuard rules here.
# By default, the flags in this file are appended to flags specified
# in /usr/local/Cellar/android-sdk/24.3.3/tools/proguard/proguard-android.txt
# You can edit the include path and order by changing the proguardFiles
# directive in build.gradle.
#
# For more details, see
#   http://developer.android.com/guide/developing/tools/proguard.html

# react-native-reanimated
-keep class com.swmansion.reanimated.** { *; }
-keep class com.facebook.react.turbomodule.** { *; }

# Add any project specific keep options here:

# ---------------------------------------------------------------------------
# R8 turned on 2026-09-22, because Play reported "DEX code optimization is below
# our threshold — Obfuscation (1%)" with a February 2027 deadline.
#
# R8 renames and deletes whatever it cannot see being used. Everything below is
# reached by NAME at runtime, so R8 cannot see it and would strip it: the app
# would then break only in release builds, never in debug. Keep these by hand.
# ---------------------------------------------------------------------------

# The Brother printer SDK and its wrapper. The kiosk prints kids' pickup labels
# and visitor badges through these, and the SDK is a prebuilt AAR that ships no
# keep rules of its own. Losing this breaks printing at a welcome desk.
-keep class com.brother.** { *; }
-keep class com.rnbrotherprinters.** { *; }
-dontwarn com.brother.**

# Expo looks its modules up by class name through its own registry.
-keep class expo.modules.** { *; }
-keep class * implements expo.modules.core.interfaces.Package { *; }

# The React Native bridge finds native modules and view managers by annotation
# and by name, never by a direct call R8 can follow.
-keep @com.facebook.react.module.annotations.ReactModule class * { *; }
-keepclassmembers class * { @com.facebook.react.bridge.ReactMethod <methods>; }
-keep class * extends com.facebook.react.bridge.ReactContextBaseJavaModule { *; }
-keep class * extends com.facebook.react.uimanager.ViewManager { *; }
-keep class * implements com.facebook.react.ReactPackage { *; }

# ML Kit barcode scanning, behind the kiosk QR scanner.
-keep class com.google.mlkit.** { *; }
-dontwarn com.google.mlkit.**
