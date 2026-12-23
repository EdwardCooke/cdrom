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
}) {
  const [open, setOpen] = useState(false);
  const [filterValue, setFilterValue] = useState('');
  const selectedOption = options.find(option => String(option.value) === String(value));
  const selectedText = selectedOption ? selectedOption.label : placeholder;
  const needle = filterValue.trim().toLowerCase();
  const items = (needle
    ? options.filter(option => option.label.toLowerCase().includes(needle))
    : options).map(option => ({
    id: String(option.value),
    text: option.label,
    selected: String(option.value) === String(value),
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
      selected={selectedOption ? {id: String(selectedOption.value)} : undefined}
      onSelectedChange={item => {
        if (!item) return;
        onChange?.({target: {value: item.id}});
        setOpen(false);
      }}
      items={items}
    />
  );
}
