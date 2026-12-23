import React from 'react';
import {TextInput} from '@primer/react';
import {SelectPicker} from '../components/SelectPicker';
import {SearchIcon, TriangleDownIcon, TriangleUpIcon} from '@primer/octicons-react';

// A reusable search box + page-size selector for the admin lists. The search
// filters client-side (the lists are small); the page size is configurable
// (10 / 20 / 50 / 100 / All). Both are controlled by the parent, which owns
// the filtered + paged rendering.

export const PAGE_SIZES = [10, 20, 50, 100, 'all'];

// The page-size preference is stored per list (keyed by `storageKey`) so the
// chosen value is reused when returning to the page.
const PAGE_SIZE_STORAGE_PREFIX = 'cdrom-ui-page-size:';

export function readStoredPageSize(storageKey, fallback) {
  try {
    const stored = window.localStorage.getItem(PAGE_SIZE_STORAGE_PREFIX + storageKey);
    if (stored === 'all') return 'all';
    const parsed = Number(stored);
    if (PAGE_SIZES.includes(parsed)) return parsed;
  } catch {
    // Storage unavailable (private mode): fall back to the default.
  }
  return fallback;
}

export function storePageSize(storageKey, pageSize) {
  try {
    window.localStorage.setItem(PAGE_SIZE_STORAGE_PREFIX + storageKey, String(pageSize));
  } catch {
    // Storage unavailable: the choice still applies this session.
  }
}

// Filter a list of items by a query across the given accessor results (all
// fields). The match is case-insensitive substring on any field's string form.
export function filterItems(items, query, accessors) {
  const trimmed = (query || '').trim().toLowerCase();
  if (!trimmed) return items;
  return items.filter(item =>
    accessors.some(accessor => {
      const value = accessor(item);
      if (value === undefined || value === null) return false;
      if (Array.isArray(value)) return value.some(entry => String(entry).toLowerCase().includes(trimmed));
      return String(value).toLowerCase().includes(trimmed);
    }),
  );
}

// Slice a list to the current page. `page` is 1-based; 'all' returns everything.
export function paginate(items, page, pageSize) {
  if (pageSize === 'all') return items;
  const start = (page - 1) * pageSize;
  return items.slice(start, start + pageSize);
}

// Sort a list by a column accessor. `direction` is 'asc' or 'desc'; the sort
// is stable and case-insensitive on the accessor's string form (numbers sort
// numerically). Returns a new array; the input is not mutated.
export function sortItems(items, accessor, direction) {
  const factor = direction === 'desc' ? -1 : 1;
  return [...items].sort((a, b) => {
    const av = accessor(a);
    const bv = accessor(b);
    if (av === bv) return 0;
    if (av === undefined || av === null) return 1;
    if (bv === undefined || bv === null) return -1;
    if (typeof av === 'number' && typeof bv === 'number') return (av - bv) * factor;
    return String(av).localeCompare(String(bv), undefined, {numeric: true, sensitivity: 'base'}) * factor;
  });
}

// A sortable column header: a button that toggles asc/desc (and resets to the
// given default direction on first click). The active column shows a caret;
// inactive columns show a faint neutral caret so the row reads as sortable.
export function SortableHeader({label, column, sort, onSort, align}) {
  const active = sort && sort.column === column;
  const direction = active ? sort.direction : null;
  const icon = direction === 'asc'
    ? <TriangleUpIcon size={12} />
    : direction === 'desc'
      ? <TriangleDownIcon size={12} />
      : <TriangleDownIcon size={12} className="list-header-icon-idle" />;
  return (
    <button
      type="button"
      className={align === 'right' ? 'list-header list-header-right' : 'list-header'}
      aria-sort={active ? (direction === 'asc' ? 'ascending' : 'descending') : 'none'}
      onClick={() => onSort(column, direction === 'asc' ? 'desc' : 'asc')}
    >
      <span>{label}</span>
      {icon}
    </button>
  );
}

// The pager: right-aligned, showing the current page number, the page-size
// selector, and the item count. Rendered above AND below the list so it is
// reachable when scrolled to the bottom of a long list.
export function ListPager({page, pageSize, pageCount, onPageChange, onPageSizeChange, total, filteredTotal}) {
  const clampedPage = Math.min(page, pageCount);
  return (
    <div className="list-pager">
      <span className="list-count">{filteredTotal === total ? `${total} items` : `${filteredTotal} of ${total} items`}</span>
      {pageSize !== 'all' && pageCount > 1 && (
        <div className="list-page-controls">
          <button
            type="button"
            className="list-page-button"
            disabled={clampedPage <= 1}
            onClick={() => onPageChange(clampedPage - 1)}
            aria-label="Previous page"
          >
            ‹
          </button>
          <span className="list-page-label">Page {clampedPage} of {pageCount}</span>
          <button
            type="button"
            className="list-page-button"
            disabled={clampedPage >= pageCount}
            onClick={() => onPageChange(clampedPage + 1)}
            aria-label="Next page"
          >
            ›
          </button>
        </div>
      )}
      <SelectPicker
        aria-label="Page size"
        value={String(pageSize)}
        onChange={event => onPageSizeChange(event.target.value === 'all' ? 'all' : Number(event.target.value))}
        size="small"
        options={PAGE_SIZES.map(size => ({
          value: String(size),
          label: size === 'all' ? 'All' : `${size} / page`,
        }))}
      />
    </div>
  );
}

// The search box (kept separate from the pager so the pager can render both
// above and below the list).
export function ListSearch({query, onQueryChange}) {
  return (
    <div className="list-search">
      <TextInput
        aria-label="Search"
        leadingVisual={<SearchIcon size={16} />}
        value={query}
        onChange={event => onQueryChange(event.target.value)}
        placeholder="Search…"
        size="small"
      />
    </div>
  );
}

// The combined toolbar (search + pager) for above the list. Kept for callers
// that want both in one row; the pager alone is rendered below the list.
export function SearchAndPagination({query, onQueryChange, page, pageSize, onPageChange, onPageSizeChange, total, filteredTotal}) {
  const pageCount = pageSize === 'all' ? 1 : Math.max(1, Math.ceil(filteredTotal / pageSize));
  return (
    <div className="list-toolbar">
      <ListSearch query={query} onQueryChange={onQueryChange} />
      <ListPager
        page={page}
        pageSize={pageSize}
        pageCount={pageCount}
        onPageChange={onPageChange}
        onPageSizeChange={onPageSizeChange}
        total={total}
        filteredTotal={filteredTotal}
      />
    </div>
  );
}