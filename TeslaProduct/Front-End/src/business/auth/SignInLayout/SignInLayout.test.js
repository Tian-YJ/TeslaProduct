import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { SignInLayout } from './index.js';

test('SignInLayout renders the portal heading and marks development sign-in', () => {
  const markup = render(<SignInLayout development><p>Enter an access code</p></SignInLayout>);
  assert.match(markup, /TeslaProduct/);
  assert.match(markup, /<h1[^>]*>Industrial Analytics<\/h1>/);
  assert.match(markup, />Development</);
});
