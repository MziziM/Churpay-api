module.exports = ({ config }) => {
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

  return {
    ...baseExpo,
    icon: iosIcon,
    ios: {
      ...(baseExpo.ios ?? {}),
      icon: iosIcon,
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
