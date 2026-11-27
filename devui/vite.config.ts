import { defineConfig } from 'vite';

// The built page ships inside the jaeger_os package, so an app needs
// no Node at run time. Fixed file names keep the committed build's diff
// to the lines that actually changed.
export default defineConfig({
  base: './',
  esbuild: { jsx: 'automatic' },
  build: {
    outDir: '../jaeger_os/app/devui/web',
    emptyOutDir: true,
    rollupOptions: {
      output: {
        entryFileNames: 'assets/devui.js',
        chunkFileNames: 'assets/[name].js',
        assetFileNames: 'assets/devui[extname]',
      },
    },
  },
});
