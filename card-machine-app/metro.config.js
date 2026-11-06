// This app lives inside the main Churpay repo but is its own project. It shares the member app's look by importing
// the same files (../src/components/ui, ../src/illustrations, ../brand), so the two cannot drift apart. Every package
// still comes from this app's own node_modules (one React, one react-native).
const path = require("path");
const { getDefaultConfig } = require("expo/metro-config");

const repo = path.resolve(__dirname, "..");
const config = getDefaultConfig(__dirname);
config.projectRoot = __dirname;
config.watchFolders = [__dirname, path.join(repo, "src"), path.join(repo, "brand")];
config.server = { ...(config.server || {}), unstable_serverRoot: __dirname };
// react-native keeps a few of its own packages (e.g. @react-native/virtualized-lists) in its nested node_modules;
// with hierarchical lookup off, Metro only finds them when that folder is listed too.
config.resolver.nodeModulesPaths = [path.join(__dirname, "node_modules"), path.join(__dirname, "node_modules/react-native/node_modules")];
config.resolver.disableHierarchicalLookup = true;
module.exports = config;
