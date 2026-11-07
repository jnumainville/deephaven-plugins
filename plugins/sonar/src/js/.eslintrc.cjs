module.exports = {
  rules: {
    // ES2020 supports native iteration; explicit hot-path loops avoid temporary arrays.
    'no-restricted-syntax': [
      'error',
      'ForInStatement',
      'LabeledStatement',
      'WithStatement',
    ],
    'import/prefer-default-export': 'off',
  },
  overrides: [
    {
      files: ['src/render/*.ts'],
      rules: {
        // Native GPU flags/word math and early loop exits keep hot paths explicit.
        'no-bitwise': 'off',
        'no-continue': 'off',
        'no-restricted-globals': [
          'error',
          'window',
          'document',
          'navigator',
          'getComputedStyle',
          'requestAnimationFrame',
        ],
        'no-restricted-properties': [
          'error',
          { object: 'globalThis', property: 'window' },
          { object: 'globalThis', property: 'document' },
          { object: 'globalThis', property: 'navigator' },
        ],
      },
    },
    {
      files: ['src/model/int64.ts', 'src/__tests__/*.ts'],
      rules: { 'no-bitwise': 'off' },
    },
    {
      files: ['src/spec/sonar-spec.ts'],
      rules: { 'prettier/prettier': 'off' },
    },
    {
      files: ['src/__tests__/*.ts'],
      rules: {
        'import/no-relative-packages': 'off',
        'max-classes-per-file': ['error', 2],
      },
    },
    {
      files: ['vite.config.ts'],
      rules: { 'import/no-extraneous-dependencies': 'off' },
    },
    {
      files: ['renderer-tests/*.ts', 'playwright.renderer.config.ts'],
      rules: {
        'import/no-relative-packages': 'off',
        'import/no-extraneous-dependencies': 'off',
        // Precision scenarios intentionally reuse one canvas/device sequentially.
        'no-await-in-loop': 'off',
      },
    },
  ],
};
