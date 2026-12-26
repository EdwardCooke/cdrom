import React, {useState} from 'react';
import {Button} from '@primer/react';

// A dual-list transfer control: items move between an "Available" list and a
// "Selected" list via the arrow buttons. Selection is single-item (click a
// row to select it); the arrows move the selected item across. This mirrors
// the classic available/selected picker and avoids a long checkbox grid.
//
// Props:
//   items      — every selectable value (strings).
//   selected   — the currently selected values (subset of items).
//   onChange   — called with the new selected array when an item moves.
//   disabled   — disables both lists and the arrows.
//   headings   — optional {available, selected} heading labels; defaults to
//                "Available" / "Selected".
//   emptyTexts — optional {available, selected} empty-list messages.
export function TransferPicker({
  items,
  selected,
  onChange,
  disabled = false,
  headings,
  emptyTexts,
}) {
  const [selectedAvailable, setSelectedAvailable] = useState(null);
  const [selectedSelected, setSelectedSelected] = useState(null);

  const availableHeading = headings?.available ?? 'Available';
  const selectedHeading = headings?.selected ?? 'Selected';
  const availableEmpty = emptyTexts?.available ?? 'No items available';
  const selectedEmpty = emptyTexts?.selected ?? 'No items selected';

  const available = items.filter(item => !selected.includes(item));

  function moveRight() {
    if (!selectedAvailable) return;
    onChange([...selected, selectedAvailable]);
    setSelectedAvailable(null);
  }

  function moveLeft() {
    if (!selectedSelected) return;
    onChange(selected.filter(item => item !== selectedSelected));
    setSelectedSelected(null);
  }

  return (
    <div className="role-transfer">
      <div className="role-transfer-list">
        <div className="role-transfer-heading">{availableHeading}</div>
        <div className="role-transfer-options" role="listbox" aria-label={`${availableHeading} items`}>
          {available.length === 0 && <div className="role-transfer-empty">{availableEmpty}</div>}
          {available.map(item => (
            <button
              type="button"
              key={item}
              role="option"
              aria-selected={selectedAvailable === item}
              className={selectedAvailable === item ? 'role-transfer-option selected' : 'role-transfer-option'}
              disabled={disabled}
              onClick={() => setSelectedAvailable(selectedAvailable === item ? null : item)}
            >
              {item}
            </button>
          ))}
        </div>
      </div>
      <div className="role-transfer-controls">
        <Button size="small" aria-label={`Move selected item to ${selectedHeading}`} disabled={disabled || !selectedAvailable} onClick={moveRight}>→</Button>
        <Button size="small" aria-label={`Move selected item to ${availableHeading}`} disabled={disabled || !selectedSelected} onClick={moveLeft}>←</Button>
      </div>
      <div className="role-transfer-list">
        <div className="role-transfer-heading">{selectedHeading}</div>
        <div className="role-transfer-options" role="listbox" aria-label={`${selectedHeading} items`}>
          {selected.length === 0 && <div className="role-transfer-empty">{selectedEmpty}</div>}
          {selected.map(item => (
            <button
              type="button"
              key={item}
              role="option"
              aria-selected={selectedSelected === item}
              className={selectedSelected === item ? 'role-transfer-option selected' : 'role-transfer-option'}
              disabled={disabled}
              onClick={() => setSelectedSelected(selectedSelected === item ? null : item)}
            >
              {item}
            </button>
          ))}
        </div>
      </div>
    </div>
  );
}
