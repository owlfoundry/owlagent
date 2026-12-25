use std::sync::LazyLock;

use owlagent_stream_protocol::wire::Event;
use serde_json::Value;

pub static SCHEMA: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../fixtures/agui-1.0/schema.json")).unwrap()
});
static VALIDATOR: LazyLock<jsonschema::Validator> =
    LazyLock::new(|| jsonschema::draft202012::new(&SCHEMA).unwrap());

pub fn assert_event(event: &Event) -> Value {
    let wire = serde_json::to_value(event).unwrap();
    if let Err(error) = VALIDATOR.validate(&wire) {
        panic!("{}: {error}", event.kind());
    }
    wire
}
