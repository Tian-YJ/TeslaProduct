import styles from './style.module.css';

export function Pagination({ offset, hasMore, onPage, pageSize = 50 }) {
  return <div className={styles.paging}>
    <button disabled={offset === 0} onClick={() => onPage(offset - pageSize)}>Previous</button>
    <span>Page {offset / pageSize + 1}</span>
    <button disabled={!hasMore} onClick={() => onPage(offset + pageSize)}>Next</button>
  </div>;
}
