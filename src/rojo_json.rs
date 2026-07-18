//! Rojo 7.7-compatible JSON/JSONC to ModuleScript source conversion.
//!
//! Rojo parses JSON through `jsonc-parser`, converts every number to `f64`, sorts object keys via
//! serde_json's default map, and emits a small, deterministic Luau table. Keeping this conversion
//! here lets the freshness digest describe the bytes Studio actually receives, not the JSON file
//! bytes that Rojo transforms on the way in.

use anyhow::Context;
use serde_json::Value;

pub fn to_module_source(contents: &str) -> anyhow::Result<String> {
    let value = jsonc_parser::parse_to_serde_value(contents, &Default::default())?
        .context("JSON/JSONC file did not contain a value")?;
    let mut output = String::from("return ");
    write_value(&mut output, &value, 0);
    Ok(output)
}

fn write_value(output: &mut String, value: &Value, indent: usize) {
    match value {
        Value::Null => output.push_str("nil"),
        Value::Bool(value) => output.push_str(if *value { "true" } else { "false" }),
        Value::Number(value) => output.push_str(&value.as_f64().unwrap().to_string()),
        Value::String(value) => write_string(output, value),
        Value::Array(values) => {
            output.push('{');
            for (index, value) in values.iter().enumerate() {
                write_value(output, value, indent);
                if index + 1 < values.len() {
                    output.push_str(", ");
                }
            }
            output.push('}');
        }
        Value::Object(values) => {
            output.push_str("{\n");
            for (key, value) in values {
                output.push_str(&"\t".repeat(indent + 1));
                write_key(output, key);
                output.push_str(" = ");
                write_value(output, value, indent + 1);
                output.push_str(",\n");
            }
            output.push_str(&"\t".repeat(indent));
            output.push('}');
        }
    }
}

fn write_key(output: &mut String, value: &str) {
    if is_valid_identifier(value) {
        output.push_str(value);
    } else {
        output.push('[');
        write_string(output, value);
        output.push(']');
    }
}

fn write_string(output: &mut String, value: &str) {
    output.push('"');
    for character in value.chars() {
        match character {
            '"' => output.push_str("\\\""),
            '\r' => output.push_str("\\r"),
            '\n' => output.push_str("\\n"),
            '\t' => output.push_str("\\t"),
            '\\' => output.push_str("\\\\"),
            character => output.push(character),
        }
    }
    output.push('"');
}

fn is_valid_identifier(value: &str) -> bool {
    if matches!(
        value,
        "and"
            | "break"
            | "do"
            | "else"
            | "elseif"
            | "end"
            | "false"
            | "for"
            | "function"
            | "if"
            | "in"
            | "local"
            | "nil"
            | "not"
            | "or"
            | "repeat"
            | "return"
            | "then"
            | "true"
            | "until"
            | "while"
    ) {
        return false;
    }
    let mut characters = value.chars();
    let Some(first) = characters.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && characters.all(|character| character.is_ascii_alphanumeric() || character == '_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_rojo_7_7_jsonc_source_format() {
        let source = to_module_source(
            r#"{
                // JSONC comments and trailing commas are accepted by Rojo.
                "array": [1, true, null],
                "object": { "hello-world": "line\nvalue" },
                "return": 2,
            }"#,
        )
        .unwrap();
        assert_eq!(
            source,
            "return {\n\tarray = {1, true, nil},\n\tobject = {\n\t\t[\"hello-world\"] = \"line\\nvalue\",\n\t},\n\t[\"return\"] = 2,\n}"
        );
    }
}
