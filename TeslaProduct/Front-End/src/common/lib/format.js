const count = new Intl.NumberFormat('en');

export const amount = (value) => value === null ? '—' : count.format(value);

export const rc = (code, text) =>
  [code === null ? null : 'RC ' + code, text].filter(Boolean).join(' · ') || '—';

export const shortDate = (date) => date?.slice(0, 10) || '—';

export const validThrough = (expiry) =>
  expiry ? new Date(Date.parse(expiry) - 1).toISOString().slice(0, 10) : '—';

export const todayUtc = () => new Date().toISOString().slice(0, 10);
