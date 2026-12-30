import ui from './style.module.css';

export function State({ value }) {
  const mood = ['approved', 'effective', 'available', 'enabled'].includes(value) ? 'good' :
    ['pending', 'partially approved', 'draft'].includes(value) ? 'waiting' :
    ['rejected', 'revoked', 'expired'].includes(value) ? 'bad' : '';
  return <span className={[ui.state, mood && ui[mood]].filter(Boolean).join(' ')}>{value}</span>;
}
