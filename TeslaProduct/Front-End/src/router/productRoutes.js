export const productCatalogPath = '/products';
export const productReportsRoot = '/workspace/products';

const standardSections = { daily: 'Daily', weekly: 'Weekly', monthly: 'Monthly', quarterly: 'Quarterly' };
const g548Sections = { dashboard: 'Dashboard', ...standardSections };
const productCollator = new Intl.Collator('en', { numeric: true });

export function sortProductCodes(products) {
  return [...products].sort((left, right) => {
    const priority = Number(right === 'G548') - Number(left === 'G548');
    return priority || productCollator.compare(left, right);
  });
}

export function productReportSections(product) {
  return product === 'G548' ? g548Sections : standardSections;
}

export function productReportPath(product, section) {
  const folder = productReportsRoot + '/' + product;
  return section ? folder + '/' + section : folder;
}

export function productMenuItems(session) {
  const reportProducts = new Set(session.weeklyProducts);
  const products = new Set([...reportProducts, ...session.products.map(grant => grant.product)]);
  return sortProductCodes(products).map(product => ({
    product,
    path: reportProducts.has(product) ? productReportPath(product) : productCatalogPath + '/' + product,
    sections: reportProducts.has(product) ? Object.entries(productReportSections(product)) : [],
  }));
}
