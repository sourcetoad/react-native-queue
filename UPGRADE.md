# Upgrade Guide

## Upgrading from 3.x to 4.0.0

### Breaking changes

- Realm has been replaced with SQLite via [react-native-nitro-sqlite](https://github.com/margelo/nitro-sqlite).
- `react-native-nitro-sqlite` (^10.5.1) and `react-native-nitro-modules` (>=0.35.0) are required peer dependencies.
- React Native >=0.75.0 is required.
- The undocumented `queue.realm` property has been replaced by `queue.db`.

```bash
$ npm install --save @sourcetoad/react-native-queue@^4.0.0 react-native-nitro-sqlite react-native-nitro-modules
```
