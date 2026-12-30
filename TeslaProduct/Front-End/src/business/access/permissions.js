export const roleLabels = { viewer: 'Product viewer', analyst: 'Product analyst', evidence: 'Evidence analyst' };

export const operationLabels = { view: 'View dashboard', drill: 'Drill down', source: 'View source reference' };

export const operationText = (operations) =>
  operations.map(operation => operationLabels[operation]).join(', ') || 'No product access';

export const unionOps = (...sets) => ['view', 'drill', 'source']
  .filter(operation => sets.some(set => set.includes(operation)));
