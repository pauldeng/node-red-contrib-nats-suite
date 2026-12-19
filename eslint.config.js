'use strict';

// Flat config required by ESLint 9+ (legacy .eslintrc is unsupported as of
// ESLint 10). Minimal rule set: catch real bugs (no-undef, no-case-declarations,
// no-duplicate-case, ...), warn on unused vars, defer style to Prettier.
const js = require('@eslint/js');
const globals = require('globals');
const prettier = require('eslint-config-prettier');

module.exports = [
  { ignores: ['node_modules/', 'coverage/'] },
  js.configs.recommended,
  {
    languageOptions: {
      ecmaVersion: 2022,
      sourceType: 'commonjs',
      globals: { ...globals.node },
    },
    rules: {
      'no-unused-vars': 'warn',
    },
  },
  // D17 complexity gate at the maximums measured after T10 (2026-12-20): the
  // limits may only go down. The module wrapper and the node constructor hold
  // the per-instance state and are exempt from the line limit (marked inline).
  {
    files: ['nodes/**/*.js', 'lib/**/*.js'],
    rules: {
      complexity: ['error', 37],
      'max-depth': ['error', 5],
      'max-lines-per-function': [
        'error',
        { max: 150, skipBlankLines: true, skipComments: true },
      ],
    },
  },
  prettier,
];
