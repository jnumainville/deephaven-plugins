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
  ],
};
