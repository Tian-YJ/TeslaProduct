import 'react-grid-layout/css/styles.css';
import { QueryClientProvider } from '@tanstack/react-query';
import { createRoot } from 'react-dom/client';
import { BrowserRouter } from 'react-router-dom';
import { App } from './App/index.js';
import { queryClient } from './common/lib/api.js';

const root = document.getElementById('root');
if (!root) throw new Error('Portal mount element is missing.');
createRoot(root).render(<QueryClientProvider client={queryClient}><BrowserRouter><App/></BrowserRouter></QueryClientProvider>);
