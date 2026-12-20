export const DEFAULT_SERVICE_NAME = 'conformance-svc';
export const DEFAULT_SCHEMA_URL = 'https://opentelemetry.io/schemas/1.28.0';

/**
 * Returns the base SDK resource schema URL and attributes for a given canonical scenario ID.
 * Both Reference and OTLP-MMAP modes use this identical resource definition.
 *
 * @param {string} scenarioId
 * @returns {{ schemaUrl: string, attributes: Record<string, any> }}
 */
export function getSdkResource(scenarioId) {
  const base = {
    'service.name': DEFAULT_SERVICE_NAME,
  };

  switch (scenarioId) {
    case 'A1':
      return {
        schemaUrl: '',
        attributes: {
          ...base,
          'res.str': 'hello-resource',
          'res.bool': true,
          'res.int64': 42,
          'res.float64': 3.14159,
          'res.str_arr': ['alpha', 'beta', ''],
          'res.bool_arr': [true, false, true],
          'res.int64_arr': [-1, 0, 9007199254740991],
          'res.float64_arr': [-0.5, 0.0, 2.5],
          'res.empty_str': '',
          'res.utf8': '日本語🚀',
        },
      };
    case 'A3_fill_missing':
    case 'A3_override':
    case 'A3_sdk_only':
      return {
        schemaUrl: DEFAULT_SCHEMA_URL,
        attributes: {
          ...base,
          'sdk.only.attr': 'from-sdk',
        },
      };
    case 'A4':
      return {
        schemaUrl: DEFAULT_SCHEMA_URL,
        attributes: {
          ...base,
          'service.version': '1.0.0',
        },
      };
    default:
      return {
        schemaUrl: '',
        attributes: base,
      };
  }
}
