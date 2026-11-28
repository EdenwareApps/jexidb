export default {
  testEnvironment: 'node',
  testMatch: ['**/test/**/*.test.js', '**/test/**/*.test.mjs'],
  // Coverage and open-handle detection are opt-in (npm run test:coverage):
  // both add a large overhead to every run and are not needed for a normal pass.
  collectCoverage: false,
  coverageDirectory: 'coverage',
  coverageReporters: ['text', 'lcov', 'html'],
  coveragePathIgnorePatterns: [
    '/node_modules/',
    '/test/',
    '/dist/'
  ],
  verbose: true,
  // These are on-disk integration tests (many with debugMode logging). On slower
  // machines or under load a single test can take well over 10s, which made the
  // suite flaky with a 10s budget.
  testTimeout: 30000,
  maxWorkers: 1, // Run tests sequentially to prevent memory issues
  detectOpenHandles: false, // Enable with `npm run test:coverage` to hunt resource leaks
  transform: {
    '^.+\\.mjs$': 'babel-jest',
    '^.+\\.js$': 'babel-jest'
  },
  transformIgnorePatterns: [
    'node_modules/(?!(.*\\.mjs$|p-limit|yocto-queue))'
  ],
  setupFilesAfterEnv: ['<rootDir>/test/setup.js']
};
