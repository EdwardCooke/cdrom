import React, {useState} from 'react';
import {SelectPanel} from '@primer/react';

// The ONE select-box standard for the whole app (the agent dropdown in the
// logs viewer is the reference): a Primer SelectPanel popover — a rounded,
// themed ActionList — instead of a native <select> / Primer Select, whose
// OPTION LIST is painted by the OS/browser and cannot be themed (square,
// unstyled lists). The anchor is a button dressed like the app's inputs
// (same height, radius, border, typography as the log pickers), quoting the
// selected option's text with a caret.
//
// API (deliberately close to a native <select> so call sites read the same):
//   <SelectPicker
//     aria-label="Color theme"            // or id + <label htmlFor>
//     value={colorMode}                   // string; compared against option values
//     onChange={event => setColorMode(event.target.value)}
//     options={[{value, label, disabled?, title?}, ...]}
//     disabled={false}
//     size="small" | "medium"             // small = the compact 34px anchor
//     filterable={false}                  // keep the type-ahead filter row visible
//     placeholder="Choose…"               // shown when no option matches `value`
//   />
// The onChange receives a synthetic {target: {value}} so existing handlers
// keep working verbatim. `required` is honoured by marking the anchor
// aria-required and by refusing to open an empty list (a required picker
// with no options has nothing to choose — the form's disabled submit covers
// the rest).
//
// NB: AnchoredOverlay spreads ref/listeners/aria onto the anchor but passes
// NO children — the selected text arrives via SelectPanel's closure, so the
// anchor factory takes it as an argument. The caret is ours.
function makePickerAnchor(selectedText, size) {
  return function PickerAnchor(props) {
    const {children, ...rest} = props;
    return (
      <button type="button" {...rest} className={`select-picker-anchor${size === 'small' ? ' select-picker-anchor-small' : ''}`}>
        <span className="select-picker-value">{selectedText}</span>
        <span className="select-picker-caret" aria-hidden="true">▾</span>
      </button>
    );
  };
}

export function SelectPicker({
  id,
  'aria-label': ariaLabel,
  'aria-labelledby': ariaLabelledBy,
  value,
  onChange,
  options,
  disabled = false,
  size = 'medium',
  filterable = false,
  placeholder = '',
  required = false,
  // MULTI-SELECT: value is an ARRAY of option values; the panel stays open
  // while toggling (checkbox semantics) and onChange receives
  // {target: {value: [...values]}}. The anchor quotes the selected labels
  // joined with ", " (or the placeholder when none are selected).
  multiple = false,
}) {
  const [open, setOpen] = useState(false);
  const [filterValue, setFilterValue] = useState('');
  const selectedValues = multiple
    ? (Array.isArray(value) ? value.map(String) : [])
    : (value === undefined || value === null ? [] : [String(value)]);
  const selectedOptions = options.filter(option => selectedValues.includes(String(option.value)));
  const selectedText = multiple
    ? (selectedOptions.length > 0 ? selectedOptions.map(option => option.label).join(', ') : placeholder)
    : (selectedOptions[0]?.label ?? placeholder);
  const needle = filterValue.trim().toLowerCase();
  const items = (needle
    ? options.filter(option => option.label.toLowerCase().includes(needle))
    : options).map(option => ({
    id: String(option.value),
    text: option.label,
    selected: selectedValues.includes(String(option.value)),
    ...(option.disabled ? {inactive: true} : {}),
    ...(option.title ? {description: option.title} : {}),
  }));
  return (
    <SelectPanel
      variant="anchored"
      className={filterable ? undefined : 'select-picker-no-filter'}
      open={open}
      onOpenChange={nextOpen => {
        setOpen(nextOpen);
        // A stale filter shouldn't greet the NEXT open.
        if (!nextOpen) setFilterValue('');
      }}
      renderAnchor={makePickerAnchor(selectedText, size)}
      id={id}
      aria-label={ariaLabel}
      aria-labelledby={ariaLabelledBy}
      aria-required={required || undefined}
      disabled={disabled}
      filterValue={filterValue}
      onFilterChange={setFilterValue}
      placeholder={placeholder || 'Choose…'}
      placeholderText={filterable ? 'Filter…' : undefined}
      selectionVariant={multiple ? 'multiple' : undefined}
      selected={multiple
        ? selectedOptions.map(option => ({id: String(option.value)}))
        : (selectedOptions[0] ? {id: String(selectedOptions[0].value)} : undefined)}
      onSelectedChange={selection => {
        if (multiple) {
          onChange?.({target: {value: (selection || []).map(item => item.id)}});
          return; // stay open while toggling checkboxes
        }
        if (!selection) return;
        onChange?.({target: {value: selection.id}});
        setOpen(false);
      }}
      items={items}
    />
  );
}
