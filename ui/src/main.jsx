import React from 'react';
import {createRoot} from 'react-dom/client';
// Primer's design tokens: the component CSS references semantic variables
// (--bgColor-*, --fgColor-*) that these theme files define per color mode.
// Without them the components fall back to their light-mode hex values, which
// is invisible in dark mode. Import both themes so the active one (set by
// ThemeProvider via data-color-mode) resolves.
import '@primer/primitives/dist/css/functional/themes/light.css';
import '@primer/primitives/dist/css/functional/themes/dark.css';
import App from './views/App';
import './styles.css';

const rootElement = document.getElementById('root');
if (!rootElement) throw new Error('Root element not found');

createRoot(rootElement).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>,
);
