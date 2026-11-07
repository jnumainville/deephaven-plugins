import { defineConfig } from '@playwright/test';

export default defineConfig({
  testDir: './renderer-tests',
  testMatch: '**/*.spec.ts',
  outputDir: './test-results/renderer',
  workers: 1,
  reporter: 'list',
  use: {
    baseURL: 'http://127.0.0.1:10024',
    viewport: { width: 800, height: 500 },
    launchOptions: {
      args:
        process.env.SONAR_HARDWARE_GPU === '1'
          ? ['--enable-unsafe-webgpu']
          : [
              '--enable-unsafe-webgpu',
              '--enable-unsafe-swiftshader',
              '--use-angle=swiftshader',
            ],
    },
  },
  webServer: {
    command: 'npx vite --host 127.0.0.1 --port 10024 --strictPort',
    url: 'http://127.0.0.1:10024/renderer-tests/',
    reuseExistingServer: false,
  },
});
