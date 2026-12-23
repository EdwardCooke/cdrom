import {field} from './log-utils';

// Pipeline accessors shared by the shell (the pipelines list), the pipeline
// view, and the Danger-zone components. The API marshals protobuf messages
// with encoding/json, so proto fields arrive in their Go struct form
// (PascalCase); read either casing.

export const pipelineId = pipeline => field(pipeline, 'id', 'Id');
export const pipelineName = pipeline => field(pipeline, 'name', 'Name');
export const pipelineDescription = pipeline => field(pipeline, 'description', 'Description');
// Whether the pipeline is disabled: no new runs start (manual, trigger,
// resumption, or rerun) until it is re-enabled. Absent means enabled.
export const pipelineDisabled = pipeline => field(pipeline, 'disabled', 'Disabled') === true;
// The pipeline's labels (F-29): a plain object of key/value pairs, or an empty
// object when the pipeline carries none. The API marshals the proto map as
// a JSON object; read either casing.
export const pipelineLabels = pipeline => {
  const labels = field(pipeline, 'labels', 'Labels');
  return labels && typeof labels === 'object' && !Array.isArray(labels) ? labels : {};
};
// The label chips for a pipeline, sorted by key so the row reads
// deterministically regardless of the map's iteration order.
export const sortedLabelEntries = labels => Object.entries(labels).sort(([a], [b]) => a.localeCompare(b, undefined, {sensitivity: 'base'}));
