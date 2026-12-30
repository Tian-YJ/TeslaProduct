import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { AuditLog } from './index.js';

test('AuditLog exposes product and event filters for the audit log', () => {
  const markup = render(<AuditLog/>);
  assert.match(markup, /Permission audit log/);
  assert.match(markup, /All products/);
  assert.match(markup, /All events/);
});
