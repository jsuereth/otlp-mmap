use opentelemetry::{Array, KeyValue, StringValue, Value};

pub const DEFAULT_SERVICE_NAME: &str = "conformance-svc";
pub const DEFAULT_SCHEMA_URL: &str = "https://opentelemetry.io/schemas/1.28.0";

/// Returns the base SDK resource schema URL and attributes for a given scenario ID.
/// Both Reference and OTLP-MMAP modes use this identical resource definition.
pub fn sdk_resource(scenario_id: &str) -> (Option<&'static str>, Vec<KeyValue>) {
    let mut base = vec![KeyValue::new("service.name", DEFAULT_SERVICE_NAME)];

    match scenario_id {
        "A1" => {
            base.extend([
                KeyValue::new("res.str", "hello-resource"),
                KeyValue::new("res.bool", true),
                KeyValue::new("res.int64", 42_i64),
                #[allow(clippy::approx_constant)]
                KeyValue::new("res.float64", 3.14159_f64),
                KeyValue::new(
                    "res.str_arr",
                    Value::Array(Array::String(vec![
                        StringValue::from("alpha"),
                        StringValue::from("beta"),
                        StringValue::from(""),
                    ])),
                ),
                KeyValue::new(
                    "res.bool_arr",
                    Value::Array(Array::Bool(vec![true, false, true])),
                ),
                KeyValue::new(
                    "res.int64_arr",
                    Value::Array(Array::I64(vec![-1, 0, 9_007_199_254_740_991])),
                ),
                KeyValue::new(
                    "res.float64_arr",
                    Value::Array(Array::F64(vec![-0.5, 0.0, 2.5])),
                ),
                KeyValue::new("res.empty_str", ""),
                KeyValue::new("res.utf8", "日本語🚀"),
            ]);
            (None, base)
        }
        "A3_fill_missing" | "A3_override" | "A3_sdk_only" => {
            base.push(KeyValue::new("sdk.only.attr", "from-sdk"));
            (Some(DEFAULT_SCHEMA_URL), base)
        }
        "A4" => {
            base.push(KeyValue::new("service.version", "1.0.0"));
            (Some(DEFAULT_SCHEMA_URL), base)
        }
        _ => (None, base),
    }
}
