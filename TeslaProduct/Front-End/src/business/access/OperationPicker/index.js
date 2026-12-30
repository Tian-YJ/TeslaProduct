import { operationLabels } from '../permissions.js';
import ui from './style.module.css';

export function OperationPicker({ value, change, legend = 'Operations' }) {
  return <fieldset className={ui.operations}><legend>{legend}</legend>
    {Object.keys(operationLabels).map(operation => <label key={operation}>
      <input type="checkbox" checked={value.includes(operation)} disabled={operation === 'view'} onChange={event => {
        const next = new Set(value);
        if (event.target.checked) {
          next.add(operation);
          if (operation === 'source') next.add('drill');
        } else {
          next.delete(operation);
          if (operation === 'drill') next.delete('source');
        }
        change([...next]);
      }}/>{operationLabels[operation]}
    </label>)}
  </fieldset>;
}
