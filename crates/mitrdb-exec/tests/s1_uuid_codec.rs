use mitrdb_exec::Tuple;
use mitrdb_query::Value;
#[test]
fn roundtrip() {
    let id = Value::uuid_from_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
    let vals = vec![
        Value::Uuid(id),
        Value::Text("hi".to_string()),
        Value::Int64(7),
    ];
    let buf = Tuple::serialize(&vals);
    let back = Tuple::deserialize(&buf).unwrap();
    assert_eq!(back, vals);
}
#[test]
fn truncated_uuid_fails() {
    let id = Value::uuid_from_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
    let buf = Tuple::serialize(&[Value::Uuid(id)]);
    assert!(Tuple::deserialize(&buf[..buf.len() - 5]).is_err());
}
