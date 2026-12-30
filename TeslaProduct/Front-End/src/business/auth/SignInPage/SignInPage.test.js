import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { SignInPage } from './index.js';

test('SignInPage displays configured development profiles as radio buttons on loopback only', () => {
  const development = { developmentMode: true, developmentLocalEntry: true,
    developmentProfiles: { analyst: 'All products analyst', technical: 'Technical support', operations: 'Operations' } };
  const markup = render(<SignInPage session={development}/>);
  assert.equal([...markup.matchAll(/type="radio"/g)].length, 3);
  assert.match(markup, /value="technical"\/>Technical support/);
  assert.match(markup, /value="operations"\/>Operations/);
  const lan = render(<SignInPage session={{ ...development, developmentLocalEntry: false }}/>);
  assert.match(lan, /action="\/auth\/development"/);
  assert.doesNotMatch(lan, /Development profile/);
});
