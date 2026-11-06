const baseConfig = require('../../../../jest.config.base.cjs');
const packageJson = require('./package.json');

module.exports = {
  ...baseConfig,
  displayName: packageJson.name,
  testMatch: ['**/*.test.ts', '**/*.test.tsx'],
  setupFilesAfterEnv: ['<rootDir>/jest.setup.ts'],
};
