import { create } from 'zustand';

export const defaultFilter = { date: '', basis: 'enterprise' };

export const developmentFilter = { date: '2026-11-01', basis: 'enterprise' };

export const useFilters = create(set => ({
  filters: {},
  setFilter: (product, patch) => set(state => ({
    filters: { ...state.filters, [product]: { ...defaultFilter, ...state.filters[product], ...patch } },
  })),
}));
