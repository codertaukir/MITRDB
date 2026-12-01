use mitrdb_query::Value;
#[test]
fn parse_roundtrip() {
    let s = "550e8400-e29b-41d4-a716-446655440000";
    let b = Value::uuid_from_str(s).unwrap();
    assert_eq!(Value::uuid_to_string(&b), s);
    assert_eq!(
        Value::uuid_from_str("550E8400-E29B-41D4-A716-446655440000").unwrap(),
        b
    );
}
#[test]
fn reject_bad() {
    assert!(Value::uuid_from_str("550e8400e29b41d4a716446655440000").is_none());
    assert!(Value::uuid_from_str("zz0e8400-e29b-41d4-a716-446655440000").is_none());
    assert!(Value::uuid_from_str("short").is_none());
}
#[test]
fn key_order() {
    let lo = Value::Uuid([0u8; 16]);
    let hi = Value::Uuid([255u8; 16]);
    assert!(lo < hi);
    let k = lo.to_key_bytes();
    assert_eq!(k.len(), 17);
    assert_eq!(k[0], 7);
}
