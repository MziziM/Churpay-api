module.exports = ({ config }) => {
  const demoModeEnabled = ["1", "true", "yes", "on"].includes(
    String(process.env.EXPO_PUBLIC_DEMO_MODE || "").trim().toLowerCase()
  );
  const productionBuild =
    String(process.env.EAS_BUILD_PROFILE || "").trim().toLowerCase() === "production" ||
    String(process.env.NODE_ENV || "").trim().toLowerCase() === "production";
  if (productionBuild && demoModeEnabled) {
    throw new Error("EXPO_PUBLIC_DEMO_MODE must be unset or false for production builds.");
  }

  const baseExpo = config ?? {};
  const adaptiveIcon = './assets/generated/adaptive-icon-foreground-1024.png';
  const iosIcon = './assets/generated/icon-ios-1024.png';
  const androidIcon = './assets/generated/icon-android-1024.png';
  const notificationIcon = './assets/generated/churpay-notification-mark-white.png';
  const basePlugins = Array.isArray(baseExpo.plugins) ? baseExpo.plugins : [];
  const plugins = basePlugins.map((plugin) => {
    if (Array.isArray(plugin) && plugin[0] === 'expo-notifications') {
      return [
        plugin[0],
        {
          ...(plugin[1] ?? {}),
          icon: notificationIcon,
          color: '#FFFFFF',
        },
      ];
    }
    return plugin;
  });

  if (!plugins.some((plugin) => (Array.isArray(plugin) ? plugin[0] : plugin) === 'expo-web-browser')) {
    plugins.push('expo-web-browser');
  }
  if (!plugins.some((plugin) => (Array.isArray(plugin) ? plugin[0] : plugin) === 'expo-font')) {
    plugins.push('expo-font');
  }
  if (!plugins.some((plugin) => (Array.isArray(plugin) ? plugin[0] : plugin) === 'expo-sharing')) {
    plugins.push('expo-sharing');
  }

  return {
    ...baseExpo,
    icon: iosIcon,
    ios: {
      ...(baseExpo.ios ?? {}),
      icon: iosIcon,
      usesAppleSignIn: true,
      infoPlist: {
        ...((baseExpo.ios ?? {}).infoPlist ?? {}),
        NSBluetoothAlwaysUsageDescription:
          'Allow ChurPay to use Bluetooth to connect to nearby supported devices and accessories.',
      },
    },
    android: {
      ...(baseExpo.android ?? {}),
      icon: androidIcon,
      adaptiveIcon: {
        ...((baseExpo.android ?? {}).adaptiveIcon ?? {}),
        foregroundImage: adaptiveIcon,
        backgroundColor: '#FFFFFF',
      },
    },
    plugins,
  };
};
