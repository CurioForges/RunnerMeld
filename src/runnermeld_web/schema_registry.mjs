/**
 * Declarative UI settings schema validation and in-memory registry for `runnermeld_web`.
 *
 * Only declarative UI widget metadata is held here — never configuration values
 * or business state replicas. Actual settings values are owned solely by each
 * domain, fetched live via `<domain>.get_config`, and passed straight through
 * to `<domain>.set_config`.
 */

export const ALLOWED_WIDGETS = new Set([
  "toggle",
  "text",
  "number",
  "select",
  "secret",
  "textarea",
  "kv_list",
]);

export const ALLOWED_KV_ITEM_WIDGETS = new Set([
  "text",
  "number",
  "select",
  "toggle",
]);

export class SchemaValidationError extends Error {
  constructor(message) {
    super(message);
    this.name = "SchemaValidationError";
  }
}

function requireNonEmptyString(value, fieldName) {
  if (typeof value !== "string" || !value.trim()) {
    throw new SchemaValidationError(`${fieldName} must be a non-empty string`);
  }
  return value.trim();
}

function validateOptions(options, fieldPath) {
  if (!Array.isArray(options) || options.length === 0) {
    throw new SchemaValidationError(`${fieldPath}.options must be a non-empty list`);
  }
  const normalized = [];
  const seen = new Set();
  for (let i = 0; i < options.length; i++) {
    const item = options[i];
    if (!item || typeof item !== "object" || Array.isArray(item)) {
      throw new SchemaValidationError(`${fieldPath}.options[${i}] must be an object`);
    }
    const value = requireNonEmptyString(item.value, `${fieldPath}.options[${i}].value`);
    const label = requireNonEmptyString(item.label, `${fieldPath}.options[${i}].label`);
    if (seen.has(value)) {
      throw new SchemaValidationError(`duplicate option value '${value}' in ${fieldPath}`);
    }
    seen.add(value);
    normalized.push({ value, label });
  }
  return normalized;
}

function validateField(raw, fieldPath, allowedWidgets) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    throw new SchemaValidationError(`${fieldPath} must be an object`);
  }

  const key = requireNonEmptyString(raw.key, `${fieldPath}.key`);
  const widget = requireNonEmptyString(raw.widget, `${fieldPath}.widget`);
  if (!allowedWidgets.has(widget)) {
    throw new SchemaValidationError(
      `${fieldPath}.widget '${widget}' is not supported; allowed: ${[...allowedWidgets].sort().join(", ")}`
    );
  }
  const label = requireNonEmptyString(raw.label, `${fieldPath}.label`);

  const field = {
    key,
    widget,
    label,
    required: Boolean(raw.required),
  };
  if (raw.readonly) field.readonly = true;
  if (raw.copyable) field.copyable = true;

  if (raw.description !== undefined && raw.description !== null) {
    if (typeof raw.description !== "string") {
      throw new SchemaValidationError(`${fieldPath}.description must be a string`);
    }
    field.description = raw.description;
  }

  if (raw.placeholder !== undefined && raw.placeholder !== null) {
    if (typeof raw.placeholder !== "string") {
      throw new SchemaValidationError(`${fieldPath}.placeholder must be a string`);
    }
    field.placeholder = raw.placeholder;
  }

  if (widget === "text" || widget === "textarea") {
    if (raw.max_length !== undefined && raw.max_length !== null) {
      if (!Number.isInteger(raw.max_length) || raw.max_length < 1) {
        throw new SchemaValidationError(`${fieldPath}.max_length must be a positive integer`);
      }
      field.max_length = raw.max_length;
    }
    if (widget === "text" && raw.pattern !== undefined && raw.pattern !== null) {
      if (typeof raw.pattern !== "string") {
        throw new SchemaValidationError(`${fieldPath}.pattern must be a string`);
      }
      field.pattern = raw.pattern;
    }
    if (widget === "textarea" && raw.rows !== undefined && raw.rows !== null) {
      if (!Number.isInteger(raw.rows) || raw.rows < 1 || raw.rows > 24) {
        throw new SchemaValidationError(`${fieldPath}.rows must be an integer between 1 and 24`);
      }
      field.rows = raw.rows;
    }
  } else if (widget === "number") {
    for (const bound of ["min", "max", "step"]) {
      if (raw[bound] !== undefined && raw[bound] !== null) {
        const val = raw[bound];
        if (typeof val !== "number" || !Number.isFinite(val)) {
          throw new SchemaValidationError(`${fieldPath}.${bound} must be a finite number`);
        }
        field[bound] = val;
      }
    }
    if (field.min !== undefined && field.max !== undefined && field.min > field.max) {
      throw new SchemaValidationError(`${fieldPath}.min cannot exceed max`);
    }
    if (raw.integer !== undefined) {
      field.integer = Boolean(raw.integer);
    }
    if (raw.unit !== undefined && raw.unit !== null) {
      if (typeof raw.unit !== "string") {
        throw new SchemaValidationError(`${fieldPath}.unit must be a string`);
      }
      field.unit = raw.unit;
    }
  } else if (widget === "select") {
    field.options = validateOptions(raw.options, fieldPath);
  } else if (widget === "kv_list") {
    if (!Array.isArray(raw.item_fields) || raw.item_fields.length === 0) {
      throw new SchemaValidationError(`${fieldPath}.item_fields must be a non-empty list`);
    }
    const normalizedItems = [];
    const seenSubkeys = new Set();
    for (let i = 0; i < raw.item_fields.length; i++) {
      const parsed = validateField(
        raw.item_fields[i],
        `${fieldPath}.item_fields[${i}]`,
        ALLOWED_KV_ITEM_WIDGETS
      );
      if (seenSubkeys.has(parsed.key)) {
        throw new SchemaValidationError(`duplicate item_field key '${parsed.key}' in ${fieldPath}`);
      }
      seenSubkeys.add(parsed.key);
      normalizedItems.push(parsed);
    }
    field.item_fields = normalizedItems;
    if (raw.max_items !== undefined && raw.max_items !== null) {
      if (!Number.isInteger(raw.max_items) || raw.max_items < 1) {
        throw new SchemaValidationError(`${fieldPath}.max_items must be a positive integer`);
      }
      field.max_items = raw.max_items;
    }
  }

  return field;
}

export function validateSettingsSchema(domainId, payload) {
  const owner = requireNonEmptyString(domainId, "domain_id");
  if (!payload || typeof payload !== "object" || Array.isArray(payload)) {
    throw new SchemaValidationError("settings schema payload must be a JSON object");
  }

  const groupTitle = requireNonEmptyString(payload.group_title, "group_title");
  const groupDescription = payload.group_description ?? "";
  if (typeof groupDescription !== "string") {
    throw new SchemaValidationError("group_description must be a string");
  }

  const order = payload.order ?? 100;
  if (!Number.isInteger(order)) {
    throw new SchemaValidationError("order must be an integer");
  }

  if (!Array.isArray(payload.sections) || payload.sections.length === 0) {
    throw new SchemaValidationError("sections must be a non-empty list");
  }

  const sections = [];
  const seenSectionIds = new Set();
  const seenFieldKeys = new Set();

  for (let s = 0; s < payload.sections.length; s++) {
    const rawSec = payload.sections[s];
    if (!rawSec || typeof rawSec !== "object" || Array.isArray(rawSec)) {
      throw new SchemaValidationError(`sections[${s}] must be an object`);
    }
    const sectionId = requireNonEmptyString(rawSec.section_id, `sections[${s}].section_id`);
    if (seenSectionIds.has(sectionId)) {
      throw new SchemaValidationError(`duplicate section_id '${sectionId}'`);
    }
    seenSectionIds.add(sectionId);

    const title = requireNonEmptyString(rawSec.title, `sections[${s}].title`);
    const description = rawSec.description ?? "";
    if (typeof description !== "string") {
      throw new SchemaValidationError(`sections[${s}].description must be a string`);
    }

    if (!Array.isArray(rawSec.fields) || rawSec.fields.length === 0) {
      throw new SchemaValidationError(`sections[${s}].fields must be a non-empty list`);
    }

    const fields = [];
    for (let f = 0; f < rawSec.fields.length; f++) {
      const parsed = validateField(rawSec.fields[f], `sections[${s}].fields[${f}]`, ALLOWED_WIDGETS);
      if (seenFieldKeys.has(parsed.key)) {
        throw new SchemaValidationError(`duplicate field key '${parsed.key}' across sections`);
      }
      seenFieldKeys.add(parsed.key);
      fields.push(parsed);
    }

    sections.push({
      section_id: sectionId,
      title,
      description,
      fields,
    });
  }

  return {
    domain_id: owner,
    group_title: groupTitle,
    group_description: groupDescription,
    order,
    sections,
    registered_at: new Date().toISOString(),
  };
}

export class SettingsSchemaRegistry {
  constructor() {
    this._schemas = new Map();
  }

  register(domainId, payload) {
    const normalized = validateSettingsSchema(domainId, payload);
    this._schemas.set(normalized.domain_id, normalized);
    return structuredClone(normalized);
  }

  get(domainId) {
    const item = this._schemas.get(domainId);
    return item ? structuredClone(item) : null;
  }

  listAll() {
    return [...this._schemas.values()]
      .sort((a, b) => a.order - b.order || a.domain_id.localeCompare(b.domain_id))
      .map((item) => structuredClone(item));
  }
}
